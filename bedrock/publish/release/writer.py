"""Write one year of the US model release: workbook, parquet table and metadata.

Three files, named ``Cornerstone_USA_{year}_{bedrock sha}``:

- ``.xlsx``: one sheet per object in :func:`release_objects`, then the metadata
  sheets (``metadata``, ``release_info``, ``commodities_meta``,
  ``industries_meta``, ``flows``, ``indicators``, ``config_summary``).
- ``.parquet``: every object in one long table, ``object, row, column, use,
  value``, zeros left out. A vector has no ``column``. Only the import shares
  have a ``use``; their values are a second object, ``import_values``.
- ``_metadata.json``: the release info, every object's fields and the
  dimensions, the same content as the metadata sheets.

Needs ``use_import_emission_factors``: the release is the model with imports at
their foreign emissions, checked against ceda before anything is written.
"""

# ruff: noqa: PLC0415
from __future__ import annotations

import datetime
import json
import logging
import os
import typing as ta

import pandas as pd

from bedrock.publish.release.objects import ReleaseObject, release_objects

logger = logging.getLogger(__name__)

#: Columns of the long parquet table.
LONG_COLUMNS: tuple[str, ...] = ('object', 'row', 'column', 'use', 'value')
METADATA_FIELDS: tuple[str, ...] = (
    'name',
    'title',
    'rows',
    'columns',
    'unit',
    'valuation',
    'formula',
    'source',
    'description',
)


class Release(ta.NamedTuple):
    name: str
    info: dict[str, ta.Any]
    objects: list[ReleaseObject]
    values: dict[str, pd.DataFrame | pd.Series]


def release_name(year: int, git_sha: str) -> str:
    return f'Cornerstone_USA_{year}_{git_sha[:7]}'


def _release_info(name: str, config_name: str, git_sha: str) -> dict[str, ta.Any]:
    from bedrock.transform.eeio.derived import _ceda_us_files
    from bedrock.utils.config.usa_config import get_usa_config

    cfg = get_usa_config()
    ceda = _ceda_us_files().metadata
    return {
        'release': name,
        'year': cfg.model_base_year,
        'config_name': config_name,
        'bedrock_git_sha': git_sha,
        'published_at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
        'dollar_year': cfg.model_base_year,
        'gwp': cfg.ipcc_ar_version,
        'units': 'kg CO2e of each gas (rows of B and M); USD',
        'use_import_emission_factors': cfg.use_import_emission_factors,
        'import_emission_factors_version': cfg.import_emission_factors_version,
        'ceda_bedrock_snapshot_key': ceda['bedrock_snapshot_key'],
        'ceda_footprint_scope': ceda['footprint_scope'],
        'equations': (
            'EPA 600/R-23/319, Consumption-Based Greenhouse Gas Inventories for '
            'Northeastern States (2024), Appendix C'
        ),
        'note': (
            'Adom, Aimp and B are ceda\'s US matrices: ceda rebalances trade and '
            'adds international air and water CO2, so they differ from bedrock\'s '
            'own snapshots. Final demand also comes from ceda, to match them.'
        ),
    }


def _dimensions() -> dict[str, pd.DataFrame]:
    """The metadata tables for the axes, as in the model workbook."""
    from bedrock.publish.excel.writer import (
        _build_commodities_meta_df,
        _build_flows_df,
        _build_indicators_df,
        _build_industries_meta_df,
    )

    return {
        'commodities_meta': _build_commodities_meta_df(),
        'industries_meta': _build_industries_meta_df(),
        'flows': _build_flows_df(),
        'indicators': _build_indicators_df(),
    }


def build_release(config_name: str, git_sha: str) -> Release:
    """Build and check every object for the configured year."""
    from bedrock.transform.eeio.derived import derive_consumption_footprint_usa
    from bedrock.utils.config.usa_config import get_usa_config

    cfg = get_usa_config()
    if not cfg.use_import_emission_factors:
        raise ValueError('the release needs use_import_emission_factors on')
    # Both raise unless bedrock rebuilds ceda's US M and footprint.
    derive_consumption_footprint_usa()
    objects = release_objects()
    values = {obj.name: obj.getter() for obj in objects}
    name = release_name(cfg.model_base_year, git_sha)
    return Release(name, _release_info(name, config_name, git_sha), objects, values)


def metadata_frame(release: Release) -> pd.DataFrame:
    """One row per object: its fields, sheet and shape."""
    rows = []
    for obj in release.objects:
        value = release.values[obj.name]
        row = {field: getattr(obj, field) for field in METADATA_FIELDS}
        row['sheet'] = obj.name
        row['shape'] = ' x '.join(str(n) for n in value.shape)
        rows.append(row)
    return pd.DataFrame(rows)


def long_table(release: Release) -> pd.DataFrame:
    """Every object as ``object, row, column, use, value``, zeros left out."""
    parts = []
    for obj in release.objects:
        value = release.values[obj.name]
        if obj.name == 'import_shares':
            shares = ta.cast(pd.DataFrame, value)
            for field, label in (
                ('CountryShare', 'import_shares'),
                ('ImportValue', 'import_values'),
            ):
                parts.append(
                    pd.DataFrame(
                        {
                            'object': label,
                            'row': shares['Sector'],
                            'column': shares['Country'],
                            'use': shares['Use'],
                            'value': shares[field],
                        }
                    )
                )
            continue
        if isinstance(value, pd.Series):
            frame = pd.DataFrame(
                {'row': value.index.astype(str), 'column': '', 'value': value}
            )
        else:
            stacked = value.stack()
            frame = pd.DataFrame(
                {
                    'row': stacked.index.get_level_values(0).astype(str),
                    'column': stacked.index.get_level_values(1).astype(str),
                    'value': stacked.to_numpy(),
                }
            )
        parts.append(frame.assign(object=obj.name, use=''))
    out = pd.concat(parts, ignore_index=True)[list(LONG_COLUMNS)]
    out['value'] = out['value'].astype(float)
    return out[out['value'] != 0.0].reset_index(drop=True)


def _metadata_json(
    release: Release, dimensions: dict[str, pd.DataFrame]
) -> dict[str, ta.Any]:
    return {
        'release': release.info,
        'files': {
            'xlsx': 'one sheet per object, then the metadata sheets',
            'parquet': {
                'columns': list(LONG_COLUMNS),
                'note': (
                    'zeros left out; a vector has an empty column; only '
                    'import_shares and import_values have a use'
                ),
            },
        },
        'objects': metadata_frame(release).to_dict(orient='records'),
        'dimensions': {
            name: frame.to_dict(orient='records') for name, frame in dimensions.items()
        },
    }


def write_release(
    release: Release, out_dir: str, *, config_name: str
) -> dict[str, str]:
    """Write the three files; returns their paths."""
    from bedrock.publish.excel.writer import _build_config_summary_df

    os.makedirs(out_dir, exist_ok=True)
    paths = {
        'xlsx': os.path.join(out_dir, f'{release.name}.xlsx'),
        'parquet': os.path.join(out_dir, f'{release.name}.parquet'),
        'json': os.path.join(out_dir, f'{release.name}_metadata.json'),
    }
    dimensions = _dimensions()
    meta = metadata_frame(release)
    info = pd.DataFrame(
        {'field': list(release.info), 'value': [str(v) for v in release.info.values()]}
    )

    with pd.ExcelWriter(paths['xlsx'], engine='openpyxl') as writer:
        for obj in release.objects:
            value = release.values[obj.name]
            if obj.name == 'import_shares':
                ta.cast(pd.DataFrame, value).to_excel(
                    writer, sheet_name=obj.name, index=False, freeze_panes=(1, 0)
                )
            elif isinstance(value, pd.Series):
                value.rename(obj.name).to_frame().to_excel(
                    writer, sheet_name=obj.name, freeze_panes=(1, 1)
                )
            else:
                value.to_excel(writer, sheet_name=obj.name, freeze_panes=(1, 1))
        meta.to_excel(writer, sheet_name='metadata', index=False, freeze_panes=(1, 1))
        info.to_excel(writer, sheet_name='release_info', index=False)
        for name, frame in dimensions.items():
            frame.to_excel(writer, sheet_name=name, index=False)
        _build_config_summary_df(config_name).to_excel(
            writer, sheet_name='config_summary', index=False
        )

    long_table(release).to_parquet(paths['parquet'], index=False)
    with open(paths['json'], 'w', encoding='utf-8') as f:
        json.dump(_metadata_json(release, dimensions), f, indent=2, default=str)
    logger.info('release: wrote %s', paths)
    return paths
