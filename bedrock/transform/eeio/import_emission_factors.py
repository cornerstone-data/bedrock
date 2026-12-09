"""US import emission factors: read, check and cast ceda's factor files (#1365).

ceda's global model works out what a dollar of each US import emits. It uploads
the result as an ordinary extract input to
``gs://cornerstone-default/extract/input-data/CEDA_US_ImportEmissionFactors/{year}/``
(cornerstone-data/ceda#1175). Bedrock reads only these two files:

- ``US_import_emission_factors_{year}_{ceda_sha}.csv``: the factors, kg CO2e per
  dollar of US imports at the US port (customs value, freight, insurance and
  duty), which is how ``Aimp`` is valued.
- ``US_import_emission_factors_{year}_{ceda_sha}_metadata.json``: what they were
  built from. :data:`METADATA_KEYS` lists the keys bedrock needs.

Every check raises :class:`ImportEmissionFactorError`, naming the mismatch, so a
build never runs on factors made for a different model.
"""

from __future__ import annotations

import json
import logging
import os
import typing as ta
from collections.abc import Callable, Mapping

import numpy as np
import pandas as pd

from bedrock.utils.io.gcp import GCS_CORNERSTONE, download_gcs_file_if_not_exists
from bedrock.utils.io.gcp_paths import gcs_extract_input_path
from bedrock.utils.io.local_extract_input_data import local_extract_input_dir

logger = logging.getLogger(__name__)

SOURCE = 'CEDA_US_ImportEmissionFactors'
FILE_STEM = 'US_import_emission_factors'

CSV_COLUMNS: tuple[str, ...] = (
    'Sector',
    'Flowable',
    'Context',
    'Unit',
    'FlowAmount',
    'Use',
    'Year',
    'ReferenceCurrency',
    'PriceType',
)
METADATA_KEYS: tuple[str, ...] = (
    'ceda_sha',
    'bedrock_snapshot_key',
    'gwp_basis',
    'dollar_year',
    'valuation',
    'build_check_passed',
)

UNIT = 'kg CO2e'
CURRENCY = 'USD'
PRICE_TYPE = 'producer'
VALUATION = 'us_port_value'

INTERMEDIATE = 'intermediate'
FINAL = 'final'

#: Sectors ceda drops because the US imports none of them. Customs duty is a tax
#: on imports, so it has no import row. Any other missing sector is an error.
SECTORS_WITHOUT_IMPORTS: tuple[str, ...] = ('4200ID',)


class ImportEmissionFactorError(ValueError):
    """The factor files do not fit the model being built."""


class ImportEmissionFactors(ta.NamedTuple):
    """Gas x commodity factors, with the rows and columns of ``B``."""

    M_m: pd.DataFrame
    #: Factors for imports bought by final users. ``None`` when the file has
    #: none: ceda adds them in a later build (cornerstone-data/ceda#1176).
    M_m_fd: pd.DataFrame | None


def load_import_emission_factor_files(
    year: int, version: str
) -> tuple[pd.DataFrame, dict[str, ta.Any]]:
    """The factor table and its metadata, downloaded if not already local."""
    stem = f'{FILE_STEM}_{year}_{version}'
    sub_bucket = gcs_extract_input_path(SOURCE, year)
    local_dir = local_extract_input_dir(SOURCE, year)
    paths = []
    for name in (f'{stem}.csv', f'{stem}_metadata.json'):
        path = os.path.join(local_dir, name)
        download_gcs_file_if_not_exists(name, sub_bucket, path)
        # The download helper ignores a missing object under extract/input-data.
        if not os.path.exists(path):
            raise FileNotFoundError(
                f'{GCS_CORNERSTONE}/{sub_bucket}/{name} could not be downloaded. '
                'Check import_emission_factors_version and GCS access.'
            )
        paths.append(path)
    table = pd.read_csv(paths[0], dtype={'Sector': str})
    with open(paths[1], encoding='utf-8') as f:
        metadata = json.load(f)
    return table, metadata


def accepted_snapshot_keys(
    current_key: str, config_name: str, year: int, current_key_year: int
) -> set[str]:
    """The snapshots a build of ``year`` can take factors from.

    ceda reads one snapshot per year, ``<sha>_<config>_<year>``. The bare
    ``<sha>`` is the same snapshot for ``current_key_year`` only.
    """
    keys = {f'{current_key}_{config_name}_{year}'}
    if year == current_key_year:
        keys.add(current_key)
    return keys


def check_metadata(
    metadata: Mapping[str, ta.Any],
    *,
    version: str,
    snapshot_keys: set[str],
    gwp_basis: str,
    year: int,
) -> None:
    """Raise unless the factors were built for this model."""
    missing = [key for key in METADATA_KEYS if key not in metadata]
    if missing:
        raise ImportEmissionFactorError(f'metadata is missing {missing}')
    if metadata['bedrock_snapshot_key'] not in snapshot_keys:
        raise ImportEmissionFactorError(
            f'factors were built on bedrock snapshot '
            f'{metadata["bedrock_snapshot_key"]!r}; this build needs one of '
            f'{sorted(snapshot_keys)}. Run a new ceda build on the current snapshot.'
        )
    expected: dict[str, object] = {
        'ceda_sha': version,
        'gwp_basis': gwp_basis,
        'dollar_year': year,
        'valuation': VALUATION,
        'build_check_passed': True,
    }
    for key, value in expected.items():
        if metadata[key] != value:
            raise ImportEmissionFactorError(
                f'metadata {key} is {metadata[key]!r}, expected {value!r}'
            )


def _require_only(table: pd.DataFrame, column: str, allowed: set[ta.Any]) -> None:
    other = set(table[column].unique()) - allowed
    if other:
        raise ImportEmissionFactorError(
            f'{column} has {sorted(map(str, other))}, '
            f'expected {sorted(map(str, allowed))}'
        )


def _cast(
    table: pd.DataFrame,
    use: str,
    like: pd.DataFrame,
    domestic: Callable[[], pd.DataFrame],
) -> pd.DataFrame:
    gases, sectors = list(like.index), list(like.columns)
    part = table[table['Use'] == use]
    wide = part.pivot(index='Flowable', columns='Sector', values='FlowAmount')
    for sector in SECTORS_WITHOUT_IMPORTS:
        if sector in sectors and sector not in wide.columns:
            wide[sector] = 0.0

    missing = [s for s in sectors if s not in wide.columns]
    extra = [s for s in wide.columns if s not in sectors]
    if missing or extra:
        raise ImportEmissionFactorError(
            f'{use} factors do not match the {len(sectors)} model commodities: '
            f'missing {missing[:10]}, not in the model {extra[:10]}'
        )
    wide = wide[sectors].astype(float)
    bad_rows, bad_cols = np.nonzero(~np.isfinite(wide.to_numpy()))
    if len(bad_rows):
        raise ImportEmissionFactorError(
            f'{use} factors have {len(bad_rows)} missing or non-finite values, '
            f'the first for {wide.index[bad_rows[0]]} in {sectors[bad_cols[0]]}'
        )

    lacking = [gas for gas in gases if gas not in wide.index]
    if lacking:
        # As useeior does: assume imports emit like US production, never zero.
        logger.warning('%s import factors lack %s: using M_d', use, lacking)
        wide = pd.concat([wide, domestic().loc[lacking, sectors]])
    out = wide.loc[gases]
    out.index.name = like.index.name
    out.columns.name = like.columns.name
    return out


def build_import_emission_factors(
    table: pd.DataFrame,
    *,
    year: int,
    like: pd.DataFrame,
    domestic: Callable[[], pd.DataFrame],
) -> ImportEmissionFactors:
    """Check the long table and cast it to the rows and columns of ``like``.

    ``like`` is ``B``. ``domestic`` returns ``M_d`` and is called only when the
    table lacks a gas: that row then takes its domestic value.
    """
    absent = [c for c in CSV_COLUMNS if c not in table.columns]
    if absent:
        raise ImportEmissionFactorError(f'factor table is missing columns {absent}')
    _require_only(table, 'Flowable', set(like.index))
    _require_only(table, 'Use', {INTERMEDIATE, FINAL})
    _require_only(table, 'Unit', {UNIT})
    _require_only(table, 'Year', {year})
    _require_only(table, 'ReferenceCurrency', {CURRENCY})
    _require_only(table, 'PriceType', {PRICE_TYPE})
    keys = ['Use', 'Flowable', 'Sector']
    repeated = table[table.duplicated(keys)]
    if not repeated.empty:
        raise ImportEmissionFactorError(
            f'{len(repeated)} repeated rows, the first for '
            f'{repeated[keys].iloc[0].to_dict()}'
        )
    uses = set(table['Use'])
    if INTERMEDIATE not in uses:
        raise ImportEmissionFactorError('factor table has no intermediate factors')
    return ImportEmissionFactors(
        M_m=_cast(table, INTERMEDIATE, like, domestic),
        M_m_fd=_cast(table, FINAL, like, domestic) if FINAL in uses else None,
    )
