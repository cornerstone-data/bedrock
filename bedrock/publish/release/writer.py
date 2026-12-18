"""Write one year of the US model release: a workbook and its metadata.

A workbook per year, and one metadata json and one parquet for every year:

- ``Cornerstone_EEIO_v{major}_{minor}_US_{year}.xlsx``, written into the Cornerstone dataset template (a Drive file,
  downloaded at each build), in this order:
  ``Cover`` (the template's, filled in), ``Contents`` (one row per sheet),
  ``Data Dictionary`` (the fields of the table sheets), one sheet per object
  in :func:`release_objects` in alphabetical order, then the reference tables
  ``commodities_meta``, ``gases`` and ``gwps``. ``gwps`` gives each flowable's
  GWP: the gas rows are kg CO2e, so there is no C matrix. Row vectors are
  written as a column, transposed for readability; commodity codes are text.
- ``Cornerstone_EEIO_v{major}_{minor}_US_metadata.json``: the dataset's cover,
  contents (without shapes), dictionary and reference tables once, and under
  ``years`` each year's file, title, description, sheet shapes and the build
  it came from. Each year's
  build adds or replaces its own entry and keeps the others.
- ``Cornerstone_EEIO_v{major}_{minor}_US.parquet``: every matrix and vector of
  every year, one row per cell (see :mod:`bedrock.publish.release.parquet`).
  Data only: its metadata is the json. Each year's build replaces its own rows.

All three go in one folder locally, and in the US Matrices Drive folder with
``upload_to_drive``.

The published files name no internal tool. ``internal=True`` adds a Source
column to Contents (which model computes each table), for internal testing.

The release is the model with imports at their foreign emissions, from the ceda
build named by year and version, checked against ceda before anything is written.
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
    CedaBuild,
    ReleaseObject,
    release_objects,
)
from bedrock.publish.release.parquet import PARQUET_FIELDS, write_matrices
from bedrock.utils.emissions.ghg import GAS_NAMES

if ta.TYPE_CHECKING:
    from openpyxl.worksheet.worksheet import Worksheet

logger = logging.getLogger(__name__)

#: Drive file ``Cornerstone EEIO Dataset Template`` (sheet Cover).
TEMPLATE_DRIVE_FILE_ID = '1TBAywtOxDTNbsQ5-FqQN17Fl_viwzUvU'
#: Drive folder ``US Matrices``, where the workbooks are shared.
RELEASE_DRIVE_FOLDER_ID = '1bo7TxJTPRSs9wcFBlR452Hr_A4EKHuDR'
TEMPLATE_FONT = 'DM Sans'
DICTIONARY_SHEET = 'Data Dictionary'

#: The Cover's fields shared by every year of the dataset.
DATASET_VERSION = '1.0-2026'
DATASET_DOI = 'http://doi.org/10.5281/zenodo.25261443'
DATASET_DATE = datetime.date(2026, 12, 17)
DATASET_AUTHORS = 'Ingwersen, W., Young, B., Vendries, J., Birney, C. and Li, M.'
#: Must match the template's Publisher, which the citation repeats.
DATASET_PUBLISHER = 'Cornerstone Sustainability Data Initiative'
#: The code that built the release, at the commit it was built from.
REPO_URL = 'https://github.com/cornerstone-data/bedrock'
#: ``{year}`` is filled with the model year; the build adds where it came from.
DATASET_DESCRIPTION = (
    'This dataset includes a set of matrices and supporting data for the United '
    'States from Cornerstone EEIO model v1-2026 for {year}. The matrices are '
    'single-region with domestic and import components derived from the balanced '
    'global EEIO model in the Cornerstone schema with 405 commodities. All dollar '
    'values are in current USD (same dollar year as the model year) in producer '
    'prices, or US port value for import matrices; greenhouse gases are the only '
    'environmental flows included and they are given in kg CO2e calculated using '
    'the GWPs from the IPCC AR6 report. See more details on the documentation '
    'page.'
)

#: Commodities left out of every table: the multi-regional model has none of
#: them, so all their values are zero (checked before they are dropped).
DROPPED_COMMODITIES: tuple[str, ...] = ('4200ID',)

#: The Contents sheet's columns, each defined in the Dictionary. ``Source`` is
#: only in the internal build.
CONTENTS_COLUMNS: tuple[str, ...] = (
    'Sheet',
    'Type',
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
TRANSPOSED_NOTE = 'Shown as a column, transposed for readability.'


class Cover(ta.NamedTuple):
    """The fields of the template's Cover sheet that change with each dataset."""

    version: str = DATASET_VERSION
    description: str = DATASET_DESCRIPTION
    doi: str = DATASET_DOI
    authors: str = DATASET_AUTHORS
    #: Publication date.
    date: datetime.date = DATASET_DATE


class Release(ta.NamedTuple):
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
    ('gases', 'Gases', GAS, 'The gas rows of the matrices: name and unit.'),
    (
        'gwps',
        'Global warming potentials',
        'flowable',
        'Each greenhouse gas flowable, the gas row it is added to, and its GWP: '
        'emissions are kg of the flowable times its GWP before they are summed '
        'into gas rows.',
    ),
)


def _name_stem(version: str) -> str:
    """``Cornerstone_EEIO_v1_0_US`` for version ``1.0-2026``."""
    major_minor = version.split('-')[0].replace('.', '_')
    return f'Cornerstone_EEIO_v{major_minor}_US'


def release_name(year: int, version: str) -> str:
    """``Cornerstone_EEIO_v1_0_US_2024`` for version ``1.0-2026``."""
    return f'{_name_stem(version)}_{year}'


def parquet_name(version: str) -> str:
    """``Cornerstone_EEIO_v1_0_US.parquet``: every year's matrices and vectors."""
    return f'{_name_stem(version)}.parquet'


def metadata_name(version: str) -> str:
    """``Cornerstone_EEIO_v1_0_US_metadata.json``: one for every year's file."""
    return f'{_name_stem(version)}_metadata.json'


#: The dataset the DOI is for: every year's file together.
DATASET_NAME = 'US Matrices'


def dataset_title(year: int) -> str:
    return f'{DATASET_NAME} {year}'


def _build_info(config_name: str, git_sha: str, ceda: CedaBuild) -> dict[str, ta.Any]:
    from bedrock.transform.eeio.derived import _ceda_us_files

    mrio = _ceda_us_files(ceda.year, ceda.version).metadata
    return {
        'config_name': config_name,
        'us_model_git_sha': git_sha,
        'mrio_build': ceda.version,
        'mrio_input_snapshot_key': mrio['bedrock_snapshot_key'],
        'mrio_footprint_scope': mrio['footprint_scope'],
    }


def _dimensions() -> dict[str, pd.DataFrame]:
    """The reference tables for the axes, keyed by sheet name."""
    from bedrock.transform.allocation.derived import load_ghg_flowable_gwps

    return {
        'commodities_meta': _commodities_meta(),
        'gases': _gases(),
        'gwps': load_ghg_flowable_gwps(),
    }


def _gases() -> pd.DataFrame:
    """Each gas row of the matrices, its name and unit."""
    from bedrock.publish.excel.writer import _build_flows_df

    gases = _build_flows_df()['Flowable']
    unnamed = sorted(set(gases) - set(GAS_NAMES))
    if unnamed:
        raise ValueError(f'no name for gases {unnamed}')
    return pd.DataFrame(
        {'Gas': gases, 'Name': gases.map(GAS_NAMES), 'Unit': 'kg CO2e'}
    ).reset_index(drop=True)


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
    column in A; dropping it leaves the rest of them unchanged. phi is 1 for
    a commodity that pays no margin.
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
            # phi is 1 for a commodity that pays no margin, as the dropped ones.
            empty = 1.0 if name == 'phi' else 0.0
            dropped_values = value.reindex(value.index.intersection(drop))
            nonzero = bool((dropped_values != empty).any())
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


def build_release(config_name: str, git_sha: str, ceda_version: str) -> Release:
    """Build and check every object for the configured year from one ceda build.

    ``ceda_version`` is the ceda git sha in the names of its files on GCS.
    """
    from bedrock.transform.eeio.derived import derive_consumption_footprint_usa
    from bedrock.utils.config.usa_config import get_usa_config

    ceda = CedaBuild(get_usa_config().model_base_year, ceda_version)
    # Both raise unless bedrock rebuilds ceda's US M and footprint.
    derive_consumption_footprint_usa(*ceda)
    objects = release_objects()
    values = {obj.name: obj.getter(ceda) for obj in objects}
    check_release_values(values)
    values = drop_commodities(values)
    return Release(
        ceda.year,
        _build_info(config_name, git_sha, ceda),
        objects,
        values,
    )


def is_row_vector(value: pd.DataFrame | pd.Series) -> bool:
    """One row over a model dimension, e.g. Total GHGs by commodity."""
    return isinstance(value, pd.DataFrame) and value.shape[0] == 1


def _shape(value: pd.DataFrame | pd.Series) -> str:
    """Rows x columns in the model; a Series is a column vector, N x 1."""
    if isinstance(value, pd.Series):
        return f'{len(value)} x 1'
    return ' x '.join(str(n) for n in value.shape)


def _type(name: str, value: pd.DataFrame | pd.Series) -> str:
    if name == 'import_shares':
        return 'table'
    if isinstance(value, pd.Series) or is_row_vector(value):
        return 'vector'
    return 'matrix'


def contents_frame(
    release: Release, dimensions: dict[str, pd.DataFrame], internal: bool = False
) -> pd.DataFrame:
    """One row per sheet after the Dictionary: objects, then reference tables.

    ``internal`` keeps the Source column, for internal testing.
    """
    rows = []
    for obj in release.objects:
        value = release.values[obj.name]
        description = obj.description
        if is_row_vector(value):
            description = f'{description} {TRANSPOSED_NOTE}'
        rows.append(
            {
                'Sheet': obj.name,
                'Type': _type(obj.name, value),
                'Title': obj.title,
                'Rows': obj.rows,
                'Columns': obj.columns,
                'Unit': obj.unit,
                'Valuation': obj.valuation,
                'Formula': obj.formula,
                'Source': obj.source,
                'Description': description,
                'Shape': _shape(value),
            }
        )
    for sheet, title, row_label, description in REFERENCE_TABLES:
        if sheet in dimensions:
            rows.append(
                {
                    'Sheet': sheet,
                    'Type': 'table',
                    'Title': title,
                    'Rows': row_label,
                    'Source': 'bedrock',
                    'Description': description,
                    'Shape': _shape(dimensions[sheet]),
                }
            )
    columns = [c for c in CONTENTS_COLUMNS if internal or c != 'Source']
    return pd.DataFrame(rows).reindex(columns=columns).fillna('')


def code_link(release: Release) -> str:
    """The code the release was built from, at its commit; in the json only."""
    return f'{REPO_URL}/tree/{release.build["us_model_git_sha"]}'


def citation(cover: Cover) -> str:
    """Authors. (Year). Dataset name. Version. Publisher. DOI.

    The DOI is for every year's file, so the name has no year.
    """
    return (
        f'{cover.authors} ({cover.date.year}). {DATASET_NAME}. '
        f'Version {cover.version}. {DATASET_PUBLISHER}. {cover.doi}'
    )


def cover_fields(release: Release, cover: Cover) -> dict[str, ta.Any]:
    """The Cover sheet's values, by the label in its column B."""
    return {
        'Dataset': dataset_title(release.year),
        'Version': cover.version,
        'Description': cover.description.format(year=release.year),
        'Date': cover.date,
        'Authors': cover.authors,
        'DOI': cover.doi,
        'Recommended Citation': citation(cover),
    }


#: Cover fields whose cell links to the DOI. The citation is plain text.
_DOI_LINKED = ('DOI',)


def _fill_cover(ws: Worksheet, fields: dict[str, ta.Any]) -> None:
    """Put each value in column C, next to its label in column B."""
    from openpyxl.styles import Font

    label_rows = {
        ws.cell(row, 2).value: row
        for row in range(1, ws.max_row + 1)
        if ws.cell(row, 2).value is not None
    }
    missing = set(fields) - set(label_rows)
    if missing:
        raise ValueError(f'the template Cover has no {sorted(missing)} fields')
    publisher = (
        ws.cell(label_rows['Publisher'], 3).value if 'Publisher' in label_rows else None
    )
    if publisher != DATASET_PUBLISHER:
        raise ValueError(
            f'the template Publisher is {publisher!r}, the citation says '
            f'{DATASET_PUBLISHER!r}'
        )
    for label, value in fields.items():
        cell = ws.cell(label_rows[label], 3)
        cell.value = value
        if isinstance(value, datetime.date):
            cell.number_format = 'yyyy-mm-dd'
        if label in _DOI_LINKED and fields.get('DOI'):
            cell.hyperlink = fields['DOI']
            cell.font = Font(
                name=cell.font.name, sz=cell.font.sz, color='0563C1', underline='single'
            )


def _style_text_sheet(ws: Worksheet, widths: list[float]) -> None:
    """The template's font, a bold header, and wrapped text in wide columns."""
    from openpyxl.styles import Alignment, Font
    from openpyxl.utils import get_column_letter

    for row in ws.iter_rows():
        for cell in row:
            cell.font = Font(name=TEMPLATE_FONT, bold=cell.row == 1)
            cell.alignment = Alignment(vertical='top', wrap_text=True)
    for i, width in enumerate(widths, start=1):
        ws.column_dimensions[get_column_letter(i)].width = width


def _codes_as_text(ws: Worksheet, header: bool, first_column: bool) -> None:
    """Give the code cells Excel's Text format, so codes are never numbers."""
    if header:
        for cell in ws[1]:
            cell.number_format = '@'
    if first_column:
        for (cell,) in ws.iter_rows(min_col=1, max_col=1):
            cell.number_format = '@'


#: Turns off Excel's "number stored as text" flag on a whole sheet.
_IGNORE_NUMBER_AS_TEXT = (
    '<ignoredErrors><ignoredError sqref="A1:XFD1048576" '
    'numberStoredAsText="1"/></ignoredErrors>'
)
#: Elements that come after ignoredErrors in a worksheet (ECMA-376 order).
_AFTER_IGNORED_ERRORS = (
    '<smartTags',
    '<drawing',
    '<legacyDrawing',
    '<legacyDrawingHF',
    '<drawingHF',
    '<picture',
    '<oleObjects',
    '<controls',
    '<webPublishItems',
    '<tableParts',
    '<extLst',
    '</worksheet>',
)


def _add_ignored_errors(sheet_xml: str) -> str:
    if '<ignoredErrors' in sheet_xml:
        return sheet_xml
    at = min(
        i for i in (sheet_xml.find(tag) for tag in _AFTER_IGNORED_ERRORS) if i >= 0
    )
    return sheet_xml[:at] + _IGNORE_NUMBER_AS_TEXT + sheet_xml[at:]


def _ignore_number_stored_as_text(path: str, skip: tuple[str, ...]) -> None:
    """Add Excel's ignore setting to every sheet but ``skip``.

    openpyxl does not write ``ignoredErrors``, so it goes into the sheet XML of
    the saved file.
    """
    import re
    import shutil
    import zipfile

    with zipfile.ZipFile(path) as zin:
        workbook_xml = zin.read('xl/workbook.xml').decode('utf-8')
        rels_xml = zin.read('xl/_rels/workbook.xml.rels').decode('utf-8')
        rel_target = dict(re.findall(r'Id="([^"]+)"[^>]*Target="([^"]+)"', rels_xml))
        rel_target |= {
            rid: target
            for target, rid in re.findall(
                r'Target="([^"]+)"[^>]*Id="([^"]+)"', rels_xml
            )
        }
        skip_parts = {
            'xl/' + rel_target[rid].lstrip('/').removeprefix('xl/')
            for name, rid in re.findall(
                r'<sheet [^>]*name="([^"]+)"[^>]*r:id="([^"]+)"', workbook_xml
            )
            if name in skip
        }
        tmp = f'{path}.tmp'
        with zipfile.ZipFile(tmp, 'w', zipfile.ZIP_DEFLATED) as zout:
            for item in zin.infolist():
                data = zin.read(item.filename)
                if (
                    item.filename.startswith('xl/worksheets/sheet')
                    and item.filename not in skip_parts
                ):
                    data = _add_ignored_errors(data.decode('utf-8')).encode('utf-8')
                zout.writestr(item, data)
    shutil.move(tmp, path)


def download_template(dest_dir: str) -> str:
    """Download the dataset template from Drive into ``dest_dir``."""
    from bedrock.utils.io.gcp import download_drive_file

    path = os.path.join(dest_dir, 'Cornerstone EEIO Dataset Template.xlsx')
    download_drive_file(TEMPLATE_DRIVE_FILE_ID, path)
    return path


#: The files every year's build merges into, by their key in the paths.
SHARED_FILES = ('json', 'parquet')


def release_paths(year: int, version: str, out_dir: str) -> dict[str, str]:
    """Where one year's workbook and the dataset's json and parquet are written."""
    return {
        'xlsx': os.path.join(out_dir, f'{release_name(year, version)}.xlsx'),
        'json': os.path.join(out_dir, metadata_name(version)),
        'parquet': os.path.join(out_dir, parquet_name(version)),
    }


def _drive_release_files() -> dict[str, str]:
    """The files in the US Matrices Drive folder: id by name."""
    from bedrock.utils.io.gcp import list_drive_folder

    return {f['name']: f['id'] for f in list_drive_folder(RELEASE_DRIVE_FOLDER_ID)}


def pull_shared_files(paths: dict[str, str]) -> list[str]:
    """Replace the local json and parquet with Drive's, where Drive has them.

    Run before a build that will upload, so the year is merged into every year
    already published, not into whatever the local folder holds.
    """
    from bedrock.utils.io.gcp import download_drive_file

    on_drive = _drive_release_files()
    pulled = []
    for key in SHARED_FILES:
        name = os.path.basename(paths[key])
        if name in on_drive:
            download_drive_file(on_drive[name], paths[key])
            pulled.append(name)
    return pulled


def _years(json_path: str) -> set[str]:
    with open(json_path, encoding='utf-8') as f:
        return set(json.load(f).get('years', {}))


def check_keeps_drive_years(paths: dict[str, str]) -> None:
    """Raise if uploading would drop a year the Drive json already has."""
    from bedrock.utils.io.gcp import download_drive_file

    name = os.path.basename(paths['json'])
    on_drive = _drive_release_files()
    if name not in on_drive:
        return
    with tempfile.TemporaryDirectory() as tmp:
        drive_json = os.path.join(tmp, name)
        download_drive_file(on_drive[name], drive_json)
        missing = sorted(_years(drive_json) - _years(paths['json']))
    if missing:
        raise ValueError(
            f'Drive has years {missing} that the local {name} lacks: uploading '
            'would drop them. Build with --upload_to_drive, which merges into '
            "Drive's files first."
        )


def upload_release(paths: dict[str, str]) -> dict[str, str]:
    """Put the release files in the US Matrices Drive folder; returns their ids.

    A file already there under the same name gets a new version, so its link
    stays the same. Raises before uploading anything if the json would drop a
    year Drive already has.
    """
    from bedrock.utils.io.gcp import (
        DRIVE_MIME_JSON,
        DRIVE_MIME_PARQUET,
        DRIVE_MIME_XLSX,
        upload_drive_file,
    )

    mime_types = {
        'xlsx': DRIVE_MIME_XLSX,
        'json': DRIVE_MIME_JSON,
        'parquet': DRIVE_MIME_PARQUET,
    }
    check_keeps_drive_years(paths)
    return {
        key: upload_drive_file(path, RELEASE_DRIVE_FOLDER_ID, mime_types[key])
        for key, path in paths.items()
    }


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
            writer, sheet_name=DICTIONARY_SHEET, index=False, freeze_panes=(1, 1)
        )
        for obj in release.objects:
            value = release.values[obj.name]
            if obj.name == 'import_shares':
                ta.cast(pd.DataFrame, value).to_excel(
                    writer, sheet_name=obj.name, index=False, freeze_panes=(1, 0)
                )
                _codes_as_text(writer.sheets[obj.name], False, True)
                continue
            if obj.rows == GAS:
                # The gas rows carry the FBS name 'Flowable'; label them as gases.
                value = value.rename_axis(index=GAS)
            if isinstance(value, pd.Series):
                value.rename(obj.name).to_frame().to_excel(
                    writer, sheet_name=obj.name, freeze_panes=(1, 1)
                )
            elif is_row_vector(value):
                value.T.to_excel(writer, sheet_name=obj.name, freeze_panes=(1, 1))
            else:
                value.to_excel(writer, sheet_name=obj.name, freeze_panes=(1, 1))
            header_is_codes = obj.columns == COMMODITY and not is_row_vector(value)
            _codes_as_text(writer.sheets[obj.name], header_is_codes, True)
        for name, frame in dimensions.items():
            frame.to_excel(writer, sheet_name=name, index=False, freeze_panes=(1, 0))
            _codes_as_text(writer.sheets[name], False, name == 'commodities_meta')
        widths = {
            'Sheet': 16, 'Type': 9, 'Title': 30, 'Rows': 12, 'Columns': 12,
            'Unit': 13, 'Valuation': 16, 'Formula': 45, 'Source': 16,
            'Description': 80, 'Shape': 11,
        }  # fmt: skip
        _style_text_sheet(
            writer.sheets['Contents'], [widths[str(c)] for c in contents.columns]
        )
        _style_text_sheet(writer.sheets[DICTIONARY_SHEET], [24, 24, 90])
    _ignore_number_stored_as_text(path, skip=('Cover',))


def write_release(
    release: Release,
    cover: Cover,
    out_dir: str,
    template_path: str | None = None,
    internal: bool = False,
) -> dict[str, str]:
    """Write the workbook, and this year into the metadata json and parquet.

    Returns the three paths.

    ``template_path`` is a local copy of the dataset template; without it the
    template is downloaded from Drive. ``internal`` adds the Source column.
    """
    os.makedirs(out_dir, exist_ok=True)
    paths = release_paths(release.year, cover.version, out_dir)
    dimensions = _dimensions()
    contents = contents_frame(release, dimensions, internal=internal)
    dictionary = dictionary_frame()
    with tempfile.TemporaryDirectory() as tmp:
        template = template_path or download_template(tmp)
        _write_workbook(
            paths['xlsx'], template, release, cover, contents, dictionary, dimensions
        )

    fields = cover_fields(release, cover)
    shared = {
        'cover': {
            'Dataset': DATASET_NAME,
            **{k: v for k, v in fields.items() if k not in ('Dataset', 'Description')},
        },
        # Shape is by year: import_shares has a different number of rows each year.
        'contents': contents.drop(columns='Shape').to_dict(orient='records'),
        'dictionary': dictionary.to_dict(orient='records'),
        'dimensions': {
            name: frame.to_dict(orient='records') for name, frame in dimensions.items()
        },
        'parquet_fields': PARQUET_FIELDS,
    }
    year = {
        'file': os.path.basename(paths['xlsx']),
        'Dataset': fields['Dataset'],
        'Description': fields['Description'],
        'shapes': dict(zip(contents['Sheet'], contents['Shape'])),
        'code': code_link(release),
        'build': release.build,
    }
    write_metadata(paths['json'], shared, release.year, year)
    write_matrices(paths['parquet'], release.year, release.values)
    logger.info('release: wrote %s', paths)
    return paths


def write_metadata(
    path: str, shared: dict[str, ta.Any], year: int, entry: dict[str, ta.Any]
) -> dict[str, ta.Any]:
    """Add or replace one year in the dataset's metadata json, keeping the others.

    Returns the json as written.

    The shared parts are the latest build's; a change from what the file held
    is logged, since the other years' workbooks were written with the old ones.
    """
    meta: dict[str, ta.Any] = {}
    if os.path.exists(path):
        with open(path, encoding='utf-8') as f:
            meta = json.load(f)
    new = json.loads(json.dumps(shared, default=str))
    for key, value in new.items():
        if (
            key in meta
            and meta[key] != value
            and set(meta.get('years', {})) - {str(year)}
        ):
            logger.warning(
                'release: metadata %s changed since the other years were written', key
            )
    years = {**meta.get('years', {}), str(year): entry}
    meta = {**new, 'years': {y: years[y] for y in sorted(years)}}
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(meta, f, indent=2, default=str)
    return meta
