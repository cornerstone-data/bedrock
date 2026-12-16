"""Write one year of the US model release: a workbook and its metadata.

Two files, named ``Cornerstone_USA_{year}_{bedrock sha}``:

- ``.xlsx``, written into the Cornerstone dataset template (a Drive file,
  downloaded at each build), in this order:
  ``Cover`` (the template's, filled in), ``Contents`` (one row per sheet),
  ``Dictionary`` (every field, label, unit and symbol), one sheet per object
  in :func:`release_objects` in alphabetical order, then the reference tables
  ``commodities_meta``, ``flows`` and ``gwps``. ``gwps`` gives each flowable's
  GWP: the gas rows are kg CO2e, so there is no C matrix.
- ``_metadata.json``: the same cover, contents, dictionary and reference
  tables, plus the build it came from.

A parquet form of the objects, for fast loading in code, comes later.

Needs ``use_import_emission_factors``: the release is the model with imports at
their foreign emissions, checked against ceda before anything is written.
"""

# ruff: noqa: PLC0415
from __future__ import annotations

import datetime
import json
import logging
import os
import tempfile
import typing as ta

import pandas as pd

from bedrock.publish.release.dictionary import dictionary_frame
from bedrock.publish.release.objects import (
    COMMODITY,
    GAS,
    ReleaseObject,
    release_objects,
)

if ta.TYPE_CHECKING:
    from openpyxl.worksheet.worksheet import Worksheet

logger = logging.getLogger(__name__)

#: Drive file ``Cornerstone EEIO Dataset Template`` (sheet Cover).
TEMPLATE_DRIVE_FILE_ID = '1TBAywtOxDTNbsQ5-FqQN17Fl_viwzUvU'
#: Drive folder ``US Matrices``, where the workbooks are shared.
RELEASE_DRIVE_FOLDER_ID = '1bo7TxJTPRSs9wcFBlR452Hr_A4EKHuDR'
TEMPLATE_FONT = 'DM Sans'

#: The Cover's fields shared by every year of the dataset.
DATASET_VERSION = '1.0-2026'
DATASET_DOI = 'http://doi.org/10.5281/zenodo.25261443'
DATASET_DATE = datetime.date(2026, 12, 17)
DATASET_AUTHORS = 'See the dataset page for authors and a recommended citation.'
DATASET_DESCRIPTION = (
    'This dataset includes a set of matrices and supporting data for the United '
    'States from Cornerstone EEIO model v1-2026 for each year from 2017-2024. The '
    'matrices are single-region with domestic and import components derived from '
    'the balanced global EEIO model in the Cornerstone schema with 405 '
    'commodities. Single excel files for each year include matrices for that year '
    'and supporting data. All dollar values are in current USD (same dollar year '
    'as the model year) in producer prices, or US port value for import '
    'matrices; greenhouse gases are the only '
    'environmental flows included and they are given in kg CO2e calculated using '
    'the GWPs from the IPCC AR6 report. See more details on the documentation '
    'page.'
)

#: Commodities left out of every table: the multi-regional model has none of
#: them, so all their values are zero (checked before they are dropped).
DROPPED_COMMODITIES: tuple[str, ...] = ('4200ID',)

#: The Contents sheet's columns, each defined in the Dictionary.
CONTENTS_COLUMNS: tuple[str, ...] = (
    'Sheet',
    'Title',
    'Rows',
    'Columns',
    'Unit',
    'Valuation',
    'Formula',
    'Source',
    'Description',
    'Shape',
)


class Cover(ta.NamedTuple):
    """The fields of the template's Cover sheet that change with each dataset."""

    version: str = DATASET_VERSION
    description: str = DATASET_DESCRIPTION
    doi: str = DATASET_DOI
    authors: str = DATASET_AUTHORS
    #: Publication date.
    date: datetime.date = DATASET_DATE


class Release(ta.NamedTuple):
    name: str
    year: int
    #: Where the release came from; in the json only.
    build: dict[str, ta.Any]
    objects: list[ReleaseObject]
    values: dict[str, pd.DataFrame | pd.Series]


#: The reference tables after the objects: (sheet, title, rows, description).
REFERENCE_TABLES: tuple[tuple[str, str, str, str], ...] = (
    (
        'commodities_meta',
        'Commodities',
        COMMODITY,
        'The code and name of every commodity in the rows and '
        'columns of the matrices. Customs duties (4200ID) is left out: the '
        'multi-regional model has none, so all its values were zero.',
    ),
    ('flows', 'Gases', GAS, 'The gas rows of the matrices, and their unit.'),
    (
        'gwps',
        'Global warming potentials',
        'flowable',
        'Each greenhouse gas flowable, the gas row it is added to, and its GWP: '
        'emissions are kg of the flowable times its GWP before they are summed '
        'into gas rows.',
    ),
)


def release_name(year: int, git_sha: str) -> str:
    return f'Cornerstone_USA_{year}_{git_sha[:7]}'


def dataset_title(year: int) -> str:
    return f'US Matrices {year}'


def _build_info(config_name: str, git_sha: str) -> dict[str, ta.Any]:
    from bedrock.transform.eeio.derived import _ceda_us_files
    from bedrock.utils.config.usa_config import get_usa_config

    cfg = get_usa_config()
    ceda = _ceda_us_files().metadata
    return {
        'config_name': config_name,
        'bedrock_git_sha': git_sha,
        'import_emission_factors_version': cfg.import_emission_factors_version,
        'ceda_bedrock_snapshot_key': ceda['bedrock_snapshot_key'],
        'ceda_footprint_scope': ceda['footprint_scope'],
    }


def _dimensions() -> dict[str, pd.DataFrame]:
    """The reference tables for the axes, keyed by sheet name."""
    from bedrock.publish.excel.writer import _build_flows_df
    from bedrock.transform.allocation.derived import load_ghg_flowable_gwps

    return {
        'commodities_meta': _commodities_meta(),
        'flows': _build_flows_df(),
        'gwps': load_ghg_flowable_gwps(),
    }


def _commodities_meta() -> pd.DataFrame:
    from bedrock.publish.excel.writer import _build_commodities_meta_df

    meta = _build_commodities_meta_df()
    kept = ~meta['Code'].isin(DROPPED_COMMODITIES)
    return meta.loc[kept, ['Code', 'Name']].reset_index(drop=True)


def drop_commodities(
    values: dict[str, pd.DataFrame | pd.Series],
    codes: tuple[str, ...] = DROPPED_COMMODITIES,
) -> dict[str, pd.DataFrame | pd.Series]:
    """Take ``codes`` out of every row and column; raise if any value is not 0.

    L and Ldom have 1 on the diagonal for a commodity with a zero row and
    column in A; dropping it leaves the rest of them unchanged.
    """
    drop = list(codes)
    out: dict[str, pd.DataFrame | pd.Series] = {}
    for name, value in values.items():
        if name == 'import_shares':
            shares = ta.cast(pd.DataFrame, value)
            dropped = shares['Sector'].isin(codes)
            nonzero = bool((shares.loc[dropped, 'CountryShare'] != 0).any())
            out[name] = shares.loc[~dropped].reset_index(drop=True)
        elif isinstance(value, pd.Series):
            nonzero = bool((value.reindex(value.index.intersection(drop)) != 0).any())
            out[name] = value.drop(drop, errors='ignore')
        else:
            rest = value.copy()
            if name in ('L', 'Ldom'):
                for code in rest.index.intersection(rest.columns).intersection(drop):
                    rest.loc[code, code] -= 1.0
            rows = rest.loc[rest.index.intersection(drop)]
            cols = rest.loc[:, rest.columns.intersection(drop)]
            nonzero = bool((rows != 0).to_numpy().any() or (cols != 0).to_numpy().any())
            out[name] = value.drop(index=drop, columns=drop, errors='ignore')
        if nonzero:
            raise ValueError(f'{name} has nonzero values for {codes}; not dropping')
    return out


def check_release_values(values: dict[str, pd.DataFrame | pd.Series]) -> None:
    """Raise unless M is at least Mdom and Mdom + Mimp Aimp Ldom, cell by cell."""
    from bedrock.transform.eeio.footprint import check_M_parts

    gap = check_M_parts(
        M=ta.cast(pd.DataFrame, values['M']),
        M_d=ta.cast(pd.DataFrame, values['Mdom']),
        M_m=ta.cast(pd.DataFrame, values['Mimp']),
        A_m=ta.cast(pd.DataFrame, values['Aimp']),
        A_d=ta.cast(pd.DataFrame, values['Adom']),
    )
    logger.info('release: M >= Mdom and M = Mdom + Mimp Aimp Ldom (gap %.1e)', gap)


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
    check_release_values(values)
    values = drop_commodities(values)
    year = cfg.model_base_year
    return Release(
        release_name(year, git_sha),
        year,
        _build_info(config_name, git_sha),
        objects,
        values,
    )


def _shape(value: pd.DataFrame | pd.Series) -> str:
    return ' x '.join(str(n) for n in value.shape)


def contents_frame(
    release: Release, dimensions: dict[str, pd.DataFrame]
) -> pd.DataFrame:
    """One row per sheet after the Dictionary: objects, then reference tables."""
    rows = [
        {
            'Sheet': obj.name,
            'Title': obj.title,
            'Rows': obj.rows,
            'Columns': obj.columns,
            'Unit': obj.unit,
            'Valuation': obj.valuation,
            'Formula': obj.formula,
            'Source': obj.source,
            'Description': obj.description,
            'Shape': _shape(release.values[obj.name]),
        }
        for obj in release.objects
    ]
    for sheet, title, row_label, description in REFERENCE_TABLES:
        if sheet in dimensions:
            rows.append(
                {
                    'Sheet': sheet,
                    'Title': title,
                    'Rows': row_label,
                    'Source': 'bedrock',
                    'Description': description,
                    'Shape': _shape(dimensions[sheet]),
                }
            )
    return pd.DataFrame(rows, columns=list(CONTENTS_COLUMNS)).fillna('')


def cover_fields(release: Release, cover: Cover) -> dict[str, ta.Any]:
    """The Cover sheet's values, by the label in its column B."""
    return {
        'Dataset': dataset_title(release.year),
        'Version': cover.version,
        'Description': cover.description,
        'Date': cover.date,
        'Authors': cover.authors,
        'DOI': cover.doi,
    }


def _fill_cover(ws: Worksheet, fields: dict[str, ta.Any]) -> None:
    """Put each value in column C, next to its label in column B."""
    label_rows = {
        ws.cell(row, 2).value: row
        for row in range(1, ws.max_row + 1)
        if ws.cell(row, 2).value is not None
    }
    missing = set(fields) - set(label_rows)
    if missing:
        raise ValueError(f'the template Cover has no {sorted(missing)} fields')
    for label, value in fields.items():
        cell = ws.cell(label_rows[label], 3)
        cell.value = value
        if isinstance(value, datetime.date):
            cell.number_format = 'yyyy-mm-dd'


def _style_text_sheet(ws: Worksheet, widths: dict[str, float]) -> None:
    """The template's font, a bold header, and wrapped text in wide columns."""
    from openpyxl.styles import Alignment, Font

    for row in ws.iter_rows():
        for cell in row:
            cell.font = Font(name=TEMPLATE_FONT, bold=cell.row == 1)
            cell.alignment = Alignment(vertical='top', wrap_text=True)
    for column, width in widths.items():
        ws.column_dimensions[column].width = width


def download_template(dest_dir: str) -> str:
    """Download the dataset template from Drive into ``dest_dir``."""
    from bedrock.utils.io.gcp import download_drive_file

    path = os.path.join(dest_dir, 'Cornerstone EEIO Dataset Template.xlsx')
    download_drive_file(TEMPLATE_DRIVE_FILE_ID, path)
    return path


def upload_workbook(xlsx_path: str) -> str:
    """Put the workbook in the US Matrices Drive folder; returns its Drive id."""
    from bedrock.utils.io.gcp import DRIVE_MIME_XLSX, upload_drive_file

    return upload_drive_file(xlsx_path, RELEASE_DRIVE_FOLDER_ID, DRIVE_MIME_XLSX)


def _write_workbook(
    path: str,
    template_path: str,
    release: Release,
    cover: Cover,
    contents: pd.DataFrame,
    dictionary: pd.DataFrame,
    dimensions: dict[str, pd.DataFrame],
) -> None:
    import openpyxl

    book = openpyxl.load_workbook(template_path)
    _fill_cover(book['Cover'], cover_fields(release, cover))
    book.save(path)

    with pd.ExcelWriter(
        path, engine='openpyxl', mode='a', if_sheet_exists='error'
    ) as writer:
        contents.to_excel(
            writer, sheet_name='Contents', index=False, freeze_panes=(1, 1)
        )
        dictionary.to_excel(
            writer, sheet_name='Dictionary', index=False, freeze_panes=(1, 1)
        )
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
        for name, frame in dimensions.items():
            frame.to_excel(writer, sheet_name=name, index=False, freeze_panes=(1, 0))
        _style_text_sheet(
            writer.sheets['Contents'],
            {'A': 16, 'B': 30, 'C': 12, 'D': 12, 'E': 13, 'F': 16, 'G': 45,
             'H': 16, 'I': 80, 'J': 11},
        )  # fmt: skip
        _style_text_sheet(writer.sheets['Dictionary'], {'A': 24, 'B': 24, 'C': 90})


def write_release(
    release: Release, cover: Cover, out_dir: str, template_path: str | None = None
) -> dict[str, str]:
    """Write the workbook and the metadata JSON; returns their paths.

    ``template_path`` is a local copy of the dataset template; without it the
    template is downloaded from Drive.
    """
    os.makedirs(out_dir, exist_ok=True)
    paths = {
        'xlsx': os.path.join(out_dir, f'{release.name}.xlsx'),
        'json': os.path.join(out_dir, f'{release.name}_metadata.json'),
    }
    dimensions = _dimensions()
    contents = contents_frame(release, dimensions)
    dictionary = dictionary_frame(release.year)
    with tempfile.TemporaryDirectory() as tmp:
        template = template_path or download_template(tmp)
        _write_workbook(
            paths['xlsx'], template, release, cover, contents, dictionary, dimensions
        )

    meta = {
        'cover': cover_fields(release, cover),
        'build': release.build,
        'contents': contents.to_dict(orient='records'),
        'dictionary': dictionary.to_dict(orient='records'),
        'dimensions': {
            name: frame.to_dict(orient='records') for name, frame in dimensions.items()
        },
    }
    with open(paths['json'], 'w', encoding='utf-8') as f:
        json.dump(meta, f, indent=2, default=str)
    logger.info('release: wrote %s', paths)
    return paths
