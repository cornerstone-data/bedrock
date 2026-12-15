"""US import emission factors and ceda's US matrices: read, check and cast (#1365).

ceda's global model works out what a dollar of each US import emits. It uploads
the result as an ordinary extract input to
``gs://cornerstone-default/extract/input-data/CEDA_US_ImportEmissionFactors/{year}/``
(cornerstone-data/ceda#1175). Bedrock reads these files, each named
``{stem}_{year}_{ceda_sha}``:

- ``US_import_emission_factors`` (csv): the factors, kg CO2e per dollar of US
  imports at the US port (customs value, freight, insurance and duty).
- ``US_import_emission_factors_{year}_{ceda_sha}_metadata.json``: what they were
  built from. :data:`METADATA_KEYS` and :data:`MATRIX_METADATA` list the keys
  bedrock needs.
- ``US_import_A``, ``US_domestic_A`` and ``US_B`` (parquet): the US matrices ceda
  used. They replace ``Aimp_USA``, ``Adom_USA`` and ``B_USA`` when US ``M`` is
  built with the factors, because ceda changes all three after reading them from
  bedrock: it rebalances trade, which moves the US imports, adds US operators'
  international air and water CO2 to ``B``, and differs in 8 domestic rows.
  With bedrock's own matrices, US ``N`` misses ceda's by a median 2.2% and up to
  44% (cornerstone-data/ceda ``docs/methodology/us-import-emission-factors.md``).
- ``US_y_c`` and ``US_y_nab`` (parquet): ceda's US final demand, which goes with
  its A. ``y_c`` is households, investment and government, split into domestic
  and imported; ``y_nab`` is domestic only and includes exports.
- ``US_import_shares`` (csv): where US imports come from, by commodity, country
  and use (intermediate, final, total), as values and shares.
- ``US_import_emission_factors_reference`` (csv): ceda's US ``M`` (``usa_M``) and
  US consumption footprint by gas. Bedrock's ``M`` must rebuild ``usa_M`` to
  :data:`REBUILD_ATOL`, and its footprint ceda's to :data:`FOOTPRINT_RTOL`.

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
REFERENCE_STEM = 'US_import_emission_factors_reference'
#: Matrix name -> file stem.
MATRIX_STEMS: dict[str, str] = {
    'A_imp': 'US_import_A',
    'A_dom': 'US_domestic_A',
    'B': 'US_B',
}
#: Final demand vector -> (file stem, the columns it must have).
FINAL_DEMAND_STEMS: dict[str, tuple[str, tuple[str, ...]]] = {
    'y_c': ('US_y_c', ('domestic', 'imported')),
    'y_nab': ('US_y_nab', ('domestic',)),
}
IMPORT_SHARES_STEM = 'US_import_shares'
IMPORT_SHARES_COLUMNS: tuple[str, ...] = (
    'Sector',
    'Country',
    'Use',
    'Year',
    'ImportValue',
    'CountryShare',
)
IMPORT_SHARE_USES: tuple[str, ...] = ('intermediate', 'final', 'total')
#: Metadata total -> (vector, column) it must equal.
FINAL_DEMAND_SUMS: dict[str, tuple[str, str]] = {
    'y_c_domestic_sum': ('y_c', 'domestic'),
    'y_c_imported_sum': ('y_c', 'imported'),
    'y_nab_sum': ('y_nab', 'domestic'),
}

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
REFERENCE_COLUMNS: tuple[str, ...] = ('kind', 'Sector', 'Flowable', 'FlowAmount')
REFERENCE_M = 'usa_M'
REFERENCE_FOOTPRINT = 'usa_consumption_footprint'
METADATA_KEYS: tuple[str, ...] = (
    'ceda_sha',
    'bedrock_snapshot_key',
    'gwp_basis',
    'dollar_year',
    'valuation',
    'build_check_passed',
    'published_rebuild_max_abs',
    *FINAL_DEMAND_SUMS,
)
#: What each published matrix and vector must be.
MATRIX_METADATA: dict[str, str] = {
    'a_imp_source': 'ceda_A3_port',
    'a_imp_valuation': 'us_port_value',
    'a_dom_source': 'ceda_A1',
    'b_source': 'ceda_B_US',
    'y_domestic_valuation': 'producer',
    'y_imported_valuation': 'us_port_value',
    # ceda's footprint is M y_c: household direct emissions are added in bedrock.
    'footprint_scope': 'M_times_y_c_no_household_direct',
}

UNIT = 'kg CO2e'
CURRENCY = 'USD'
PRICE_TYPE = 'producer'
VALUATION = 'us_port_value'

INTERMEDIATE = 'intermediate'
FINAL = 'final'

#: Largest gap, kg CO2e per dollar, between bedrock's rebuilt US ``M`` and
#: ceda's, by gas and sector. Also the most ceda's own rebuild may report.
REBUILD_ATOL = 1e-10
#: Largest relative gap, by gas, between bedrock's US footprint and ceda's, and
#: between each final demand vector's total and the one in the metadata.
FOOTPRINT_RTOL = 1e-10

#: Sectors ceda drops because the US imports none of them and they have no
#: inputs or emissions in ``Adom_USA`` and ``B_USA``. Customs duty is a tax on
#: imports. They are filled with zeros; any other missing sector is an error.
SECTORS_WITHOUT_IMPORTS: tuple[str, ...] = ('4200ID',)


class ImportEmissionFactorError(ValueError):
    """The ceda files do not fit the model being built."""


class ImportEmissionFactors(ta.NamedTuple):
    """ceda's factors, with the labels of bedrock's ``B``."""

    #: Gas x commodity, per dollar of imports bought by industries.
    M_m: pd.DataFrame
    #: Gas x commodity, per dollar of imports bought by final users. ``None``
    #: when the file has none.
    M_m_fd: pd.DataFrame | None


class CedaUSMatrices(ta.NamedTuple):
    """ceda's US matrices, with the labels of bedrock's ``B``."""

    #: ceda's US import coefficients at port value, in place of ``Aimp_USA``.
    A_imp: pd.DataFrame
    #: ceda's US domestic coefficients, in place of ``Adom_USA``.
    A_dom: pd.DataFrame
    #: ceda's US direct emissions, in place of ``B_USA``.
    B: pd.DataFrame


class CedaUSFinalDemand(ta.NamedTuple):
    """ceda's US final demand by commodity, with the columns of bedrock's ``B``."""

    #: Households, investment and government, from US producers. No exports.
    y_c_d: pd.Series[float]
    #: The same, bought from imports, at US port value.
    y_c_m: pd.Series[float]
    #: ``y_c_d`` plus exports: final demand on US producers.
    y_nab: pd.Series[float]


class CedaFiles(ta.NamedTuple):
    table: pd.DataFrame
    metadata: dict[str, ta.Any]
    matrices: dict[str, pd.DataFrame]
    final_demand: dict[str, pd.DataFrame]
    reference: pd.DataFrame
    import_shares: pd.DataFrame


def _local_file(year: int, name: str) -> str:
    sub_bucket = gcs_extract_input_path(SOURCE, year)
    path = os.path.join(local_extract_input_dir(SOURCE, year), name)
    download_gcs_file_if_not_exists(name, sub_bucket, path)
    # The download helper ignores a missing object under extract/input-data.
    if not os.path.exists(path):
        raise FileNotFoundError(
            f'{GCS_CORNERSTONE}/{sub_bucket}/{name} could not be downloaded. '
            'Check import_emission_factors_version and GCS access.'
        )
    return path


def load_import_emission_factor_files(year: int, version: str) -> CedaFiles:
    """Every file of one ceda build, downloaded if not already local."""
    tag = f'{year}_{version}'
    table = pd.read_csv(
        _local_file(year, f'{FILE_STEM}_{tag}.csv'), dtype={'Sector': str}
    )
    with open(
        _local_file(year, f'{FILE_STEM}_{tag}_metadata.json'), encoding='utf-8'
    ) as f:
        metadata = json.load(f)
    matrices = {
        key: pd.read_parquet(_local_file(year, f'{stem}_{tag}.parquet'))
        for key, stem in MATRIX_STEMS.items()
    }
    final_demand = {
        key: pd.read_parquet(_local_file(year, f'{stem}_{tag}.parquet'))
        for key, (stem, _) in FINAL_DEMAND_STEMS.items()
    }
    reference = pd.read_csv(
        _local_file(year, f'{REFERENCE_STEM}_{tag}.csv'), dtype={'Sector': str}
    )
    import_shares = pd.read_csv(
        _local_file(year, f'{IMPORT_SHARES_STEM}_{tag}.csv'), dtype={'Sector': str}
    )
    return CedaFiles(table, metadata, matrices, final_demand, reference, import_shares)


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
    """Raise unless the files were built for this model."""
    missing = [k for k in (*METADATA_KEYS, *MATRIX_METADATA) if k not in metadata]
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
        **MATRIX_METADATA,
    }
    for key, value in expected.items():
        if metadata[key] != value:
            raise ImportEmissionFactorError(
                f'metadata {key} is {metadata[key]!r}, expected {value!r}'
            )
    rebuild = metadata['published_rebuild_max_abs']
    if not isinstance(rebuild, (int, float)) or not 0.0 <= rebuild <= REBUILD_ATOL:
        raise ImportEmissionFactorError(
            f'metadata published_rebuild_max_abs is {rebuild!r}: ceda could not '
            f'rebuild its own US M from the published files to {REBUILD_ATOL}'
        )
    for key in FINAL_DEMAND_SUMS:
        if not isinstance(metadata[key], (int, float)):
            raise ImportEmissionFactorError(
                f'metadata {key} is {metadata[key]!r}, expected a number'
            )


def _require_only(table: pd.DataFrame, column: str, allowed: set[ta.Any]) -> None:
    other = set(table[column].unique()) - allowed
    if other:
        raise ImportEmissionFactorError(
            f'{column} has {sorted(map(str, other))}, '
            f'expected {sorted(map(str, allowed))}'
        )


def _require_finite(name: str, frame: pd.DataFrame) -> None:
    rows, cols = np.nonzero(~np.isfinite(frame.to_numpy(dtype=float)))
    if len(rows):
        raise ImportEmissionFactorError(
            f'{name} has {len(rows)} missing or non-finite values, '
            f'the first for {frame.index[rows[0]]} in {frame.columns[cols[0]]}'
        )


def _match_sectors(
    name: str, labels: ta.Iterable[str], sectors: list[str]
) -> list[str]:
    """Sectors to fill with zeros; raises on any other difference."""
    labels = list(labels)
    if len(set(labels)) != len(labels):
        raise ImportEmissionFactorError(f'{name} repeats sector labels')
    fill = [s for s in SECTORS_WITHOUT_IMPORTS if s in sectors and s not in labels]
    missing = [s for s in sectors if s not in labels and s not in fill]
    extra = [s for s in labels if s not in sectors]
    if missing or extra:
        raise ImportEmissionFactorError(
            f'{name} does not match the {len(sectors)} model commodities: '
            f'missing {missing[:10]}, not in the model {extra[:10]}'
        )
    return fill


def _cast(
    table: pd.DataFrame,
    use: str,
    like: pd.DataFrame,
    domestic: Callable[[], pd.DataFrame],
) -> pd.DataFrame:
    gases, sectors = list(like.index), list(like.columns)
    part = table[table['Use'] == use]
    wide = part.pivot(index='Flowable', columns='Sector', values='FlowAmount')
    for sector in _match_sectors(f'{use} factors', wide.columns, sectors):
        wide[sector] = 0.0
    wide = wide[sectors].astype(float)
    _require_finite(f'{use} factors', wide)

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
    """Check the long table and cast it to ``M_m`` and ``M_m_fd``.

    Both take the rows and columns of ``like`` (``B``). ``domestic`` returns
    ``M_d`` and is called only when the table lacks a gas: that row then takes
    its domestic value. ``M_m_fd`` is ``None`` when the table has no final use.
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
    M_m = _cast(table, INTERMEDIATE, like, domestic)
    M_m_fd = _cast(table, FINAL, like, domestic) if FINAL in uses else None
    return ImportEmissionFactors(M_m=M_m, M_m_fd=M_m_fd)


def _square(name: str, raw: pd.DataFrame, sectors: list[str]) -> pd.DataFrame:
    if raw.index.name != 'sector' or raw.columns.name != 'sector':
        raise ImportEmissionFactorError(
            f'{name} axes are named {raw.index.name!r} x {raw.columns.name!r}, '
            "expected 'sector' x 'sector'"
        )
    if list(raw.index) != list(raw.columns):
        raise ImportEmissionFactorError(f'{name} rows and columns differ')
    fill = _match_sectors(name, raw.columns, sectors)
    out = raw.astype(float).reindex(index=sectors, columns=sectors)
    out.loc[fill, :] = 0.0
    out.loc[:, fill] = 0.0
    _require_finite(name, out)
    return out


def build_us_matrices(
    raw: Mapping[str, pd.DataFrame], like: pd.DataFrame
) -> CedaUSMatrices:
    """Check ceda's ``A_imp``, ``A_dom`` and ``B`` and give them ``like``'s labels.

    ``like`` is bedrock's ``B``: its gases, in its order, and its commodities.
    :data:`SECTORS_WITHOUT_IMPORTS` are added as zero rows and columns.
    """
    sectors = list(like.columns)
    A_imp = _square('US_import_A', raw['A_imp'], sectors)
    A_dom = _square('US_domestic_A', raw['A_dom'], sectors)
    if (A_imp < 0.0).to_numpy().any():
        raise ImportEmissionFactorError('US_import_A has negative coefficients')

    b = raw['B']
    if b.index.name != like.index.name or b.columns.name != 'sector':
        raise ImportEmissionFactorError(
            f'US_B axes are named {b.index.name!r} x {b.columns.name!r}, '
            f"expected {like.index.name!r} x 'sector'"
        )
    if sorted(b.index) != sorted(like.index):
        raise ImportEmissionFactorError(
            f'US_B gases are {list(b.index)}, expected {list(like.index)}'
        )
    fill = _match_sectors('US_B', b.columns, sectors)
    B = b.astype(float).reindex(index=like.index, columns=sectors)
    B.loc[:, fill] = 0.0
    _require_finite('US_B', B)

    for frame in (A_imp, A_dom):
        frame.index.name = frame.columns.name = like.columns.name
    B.index.name, B.columns.name = like.index.name, like.columns.name
    return CedaUSMatrices(A_imp=A_imp, A_dom=A_dom, B=B)


def check_M_against_reference(M: pd.DataFrame, reference: pd.DataFrame) -> float:
    """Raise unless ``M`` equals ceda's ``usa_M`` to :data:`REBUILD_ATOL`.

    Returns the largest gap. Sectors ceda leaves out must be zero in ``M``.
    """
    absent = [c for c in REFERENCE_COLUMNS if c not in reference.columns]
    if absent:
        raise ImportEmissionFactorError(f'reference is missing columns {absent}')
    usa_M = reference[reference['kind'] == REFERENCE_M].pivot(
        index='Flowable', columns='Sector', values='FlowAmount'
    )
    fill = _match_sectors('reference usa_M', usa_M.columns, list(M.columns))
    if sorted(usa_M.index) != sorted(M.index):
        raise ImportEmissionFactorError(
            f'reference usa_M gases are {list(usa_M.index)}, expected {list(M.index)}'
        )
    usa_M = usa_M.reindex(index=M.index, columns=M.columns)
    usa_M.loc[:, fill] = 0.0
    _require_finite('reference usa_M', usa_M)

    gap = (M - usa_M).abs()
    worst = float(gap.to_numpy().max())
    if worst > REBUILD_ATOL:
        by_gas = gap.max(axis=1)
        lines = []
        for gas in by_gas[by_gas > REBUILD_ATOL].index:
            top = gap.loc[gas].nlargest(5)
            cells = ', '.join(f'{s} {v:.3g}' for s, v in top.items())
            lines.append(
                f'{gas}: {int((gap.loc[gas] > REBUILD_ATOL).sum())} '
                f'sectors, largest {cells}'
            )
        raise ImportEmissionFactorError(
            f'US M misses ceda usa_M by up to {worst:.3g} kg CO2e/USD '
            f'(tolerance {REBUILD_ATOL}). ' + '; '.join(lines)
        )
    return worst


def _relative_gap(value: float, expected: float) -> float:
    return abs(value - expected) / max(abs(expected), 1.0)


def build_us_final_demand(
    raw: Mapping[str, pd.DataFrame],
    metadata: Mapping[str, ta.Any],
    like: pd.DataFrame,
) -> CedaUSFinalDemand:
    """Check ceda's US ``y_c`` and ``y_nab`` and give them ``like``'s columns.

    Each total must equal the one in the metadata to :data:`FOOTPRINT_RTOL`.
    :data:`SECTORS_WITHOUT_IMPORTS` are added as zeros.
    """
    sectors = list(like.columns)
    out: dict[str, pd.DataFrame] = {}
    for key, (stem, columns) in FINAL_DEMAND_STEMS.items():
        frame = raw[key]
        if frame.index.name != 'sector':
            raise ImportEmissionFactorError(
                f'{stem} index is named {frame.index.name!r}, expected sector'
            )
        if tuple(frame.columns) != columns:
            raise ImportEmissionFactorError(
                f'{stem} has columns {list(frame.columns)}, expected {list(columns)}'
            )
        _match_sectors(stem, frame.index, sectors)
        cast = frame.astype(float).reindex(sectors, fill_value=0.0)
        _require_finite(stem, cast)
        cast.index.name = like.columns.name
        out[key] = cast
    for meta_key, (key, column) in FINAL_DEMAND_SUMS.items():
        total = float(out[key][column].sum())
        if _relative_gap(total, metadata[meta_key]) > FOOTPRINT_RTOL:
            raise ImportEmissionFactorError(
                f'{FINAL_DEMAND_STEMS[key][0]} {column} sums to {total:.6g}, '
                f'metadata {meta_key} is {metadata[meta_key]:.6g}'
            )
    return CedaUSFinalDemand(
        y_c_d=out['y_c']['domestic'],
        y_c_m=out['y_c']['imported'],
        y_nab=out['y_nab']['domestic'],
    )


def build_import_shares(
    table: pd.DataFrame, *, year: int, like: pd.DataFrame
) -> pd.DataFrame:
    """Check ceda's import shares by commodity, country and use.

    Every commodity must be in ``like``'s columns, the year must match, values
    must be finite and not negative, and the shares of each commodity and use
    must sum to 1.
    """
    absent = [c for c in IMPORT_SHARES_COLUMNS if c not in table.columns]
    if absent:
        raise ImportEmissionFactorError(f'import shares are missing columns {absent}')
    out = table[list(IMPORT_SHARES_COLUMNS)].copy()
    _require_only(out, 'Use', set(IMPORT_SHARE_USES))
    _require_only(out, 'Year', {year})
    extra = sorted(set(out['Sector']) - set(like.columns))
    if extra:
        raise ImportEmissionFactorError(
            f'import shares have commodities outside the model: {extra[:10]}'
        )
    keys = ['Sector', 'Use', 'Country']
    if out.duplicated(keys).any():
        raise ImportEmissionFactorError('import shares repeat a commodity and country')
    values = out[['ImportValue', 'CountryShare']].astype(float)
    _require_finite('import shares', values)
    if (values < 0.0).to_numpy().any():
        raise ImportEmissionFactorError('import shares have negative values')
    sums = values['CountryShare'].groupby([out['Sector'], out['Use']]).sum()
    off = sums[(sums - 1.0).abs() > 1e-9]
    if not off.empty:
        raise ImportEmissionFactorError(
            f'import shares of {len(off)} commodity and use pairs do not sum to 1, '
            f'the first {off.index[0]} at {off.iloc[0]:.6g}'
        )
    out[['ImportValue', 'CountryShare']] = values
    return out.sort_values(keys).reset_index(drop=True)


def check_footprint_against_reference(
    footprint: pd.Series[float], reference: pd.DataFrame
) -> float:
    """Raise unless ``footprint`` equals ceda's by gas to :data:`FOOTPRINT_RTOL`.

    Returns the largest relative gap.
    """
    rows = reference[reference['kind'] == REFERENCE_FOOTPRINT]
    if rows['Flowable'].duplicated().any():
        raise ImportEmissionFactorError('reference footprint repeats gases')
    expected = rows.set_index('Flowable')['FlowAmount'].astype(float)
    if sorted(expected.index) != sorted(footprint.index):
        raise ImportEmissionFactorError(
            f'reference footprint gases are {list(expected.index)}, '
            f'expected {list(footprint.index)}'
        )
    gaps = {
        str(gas): _relative_gap(float(footprint[gas]), float(expected[gas]))
        for gas in footprint.index
    }
    failing = {gas: gap for gas, gap in gaps.items() if gap > FOOTPRINT_RTOL}
    if failing:
        detail = ', '.join(
            f'{gas} {footprint[gas] / 1e9:.6g} vs {expected[gas] / 1e9:.6g} Mt '
            f'({gap:.2e})'
            for gas, gap in failing.items()
        )
        raise ImportEmissionFactorError(
            f'US footprint misses ceda by more than {FOOTPRINT_RTOL} relative: '
            f'{detail}'
        )
    return max(gaps.values())
