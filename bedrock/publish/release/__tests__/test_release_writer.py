"""The release files from a small made-up release: workbook and json."""

from __future__ import annotations

import datetime
import json
import typing as ta
import zipfile
from pathlib import Path

import openpyxl
import pandas as pd
import pyarrow.parquet as pq
import pytest
from openpyxl.drawing.image import Image
from PIL import Image as PILImage

from bedrock.publish.release import objects as release_objects_module
from bedrock.publish.release import writer
from bedrock.publish.release.countries import country_name
from bedrock.publish.release.dictionary import dictionary_frame
from bedrock.publish.release.objects import (
    CedaBuild,
    ReleaseObject,
    release_objects,
)
from bedrock.publish.release.parquet import read_cells
from bedrock.transform.eeio import derived as eeio_derived
from bedrock.utils.config import usa_config as uc

SECTORS = pd.Index(['211000', '1111A0'], name='sector')
M = pd.DataFrame(
    [[0.0, 2.0], [3.0, 4.0]],
    index=pd.Index(['CH4', 'CO2'], name='Flowable'),
    columns=SECTORS,
)
Q = pd.Series([10.0, 0.0], index=SECTORS, name='q')
SHARES = pd.DataFrame(
    {
        'Sector': ['211000', '211000', '211000'],
        'Country': ['CAN', 'MEX', 'CAN'],
        'Use': ['total', 'total', 'final'],
        'Year': [2024, 2024, 2024],
        'ImportValue': [6.0, 4.0, 1.0],
        'CountryShare': [0.6, 0.4, 1.0],
    }
)


CEDA = CedaBuild(2024, 'c' * 40)


def _object(name: str, value: pd.DataFrame | pd.Series) -> ReleaseObject:
    return ReleaseObject(
        name,
        name.upper(),
        'gas',
        'commodity',
        'u',
        'v',
        'f',
        's',
        'd',
        lambda _b: value,
    )


N = M.sum().to_frame('Total GHGs').T.rename_axis('indicator')


def _release() -> writer.Release:
    objects = [
        _object('M', M),
        _object('n', N),
        _object('q', Q),
        _object('import_shares', SHARES),
    ]
    return writer.Release(
        2024,
        {'us_model_git_sha': 'a' * 40, 'config_name': '2026_usa_cornerstone_v1_0'},
        objects,
        {obj.name: obj.getter(CEDA) for obj in objects},
    )


GASES = {
    'gases': pd.DataFrame(
        {
            'Gas': ['CH4', 'CO2'],
            'Name': ['Methane', 'Carbon dioxide'],
            'Unit': 'kg CO2e',
        }
    )
}
COVER = writer.Cover(
    '1.0-2026',
    'A test dataset.',
    'http://doi.org/10.0/test',
    'Doe, J.',
    date=datetime.date(2026, 12, 15),
)
SHEETS = ['M', 'n', 'q', 'import_shares', 'gases']


def test_contents_has_every_sheet_type_and_shape() -> None:
    contents = writer.contents_frame(_release(), GASES)
    assert list(contents.columns) == [
        c for c in writer.CONTENTS_COLUMNS if c != 'Source'
    ]
    assert contents['Sheet'].tolist() == SHEETS
    assert contents['Shape'].tolist() == [
        '2 x 2', '1 x 2', '2 x 1', '3 x 6', '2 x 3'
    ]  # fmt: skip
    assert contents['Type'].tolist() == [
        'matrix', 'vector', 'vector', 'table', 'table'
    ]  # fmt: skip
    described = dict(zip(contents['Sheet'], contents['Description']))
    assert described['n'].endswith(writer.TRANSPOSED_NOTE)
    assert not described['q'].endswith(writer.TRANSPOSED_NOTE)


def test_cover_description_names_the_year_not_the_commit() -> None:
    description = writer.cover_fields(_release(), writer.Cover())['Description']
    assert 'v1-2026 for 2024. The matrices' in description
    assert '2017' not in description
    assert 'github' not in description and 'Generated from' not in description


def test_internal_contents_keep_the_source() -> None:
    contents = writer.contents_frame(_release(), GASES, internal=True)
    assert list(contents.columns) == list(writer.CONTENTS_COLUMNS)


def _template(path: Path) -> str:
    """A small stand-in for the Drive template: a logo and the Cover labels."""

    book = openpyxl.Workbook()
    ws = book.active
    ws.title = 'Cover'
    logo = path / 'logo.png'
    PILImage.new('RGB', (4, 4)).save(logo)
    ws.add_image(Image(str(logo)), 'A1')
    labels = ['Dataset', 'Version', 'Description', 'Date', 'Authors', 'Publisher']
    for row, label in enumerate([*labels, 'DOI', 'Recommended Citation'], 5):
        ws.cell(row, 2, label)
    ws.cell(10, 3, 'Cornerstone Sustainability Data Initiative')
    book.save(path / 'template.xlsx')
    return str(path / 'template.xlsx')


def test_write_release(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(writer, '_dimensions', lambda: GASES)
    paths = writer.write_release(
        _release(), COVER, str(tmp_path), template_path=_template(tmp_path)
    )

    book = openpyxl.load_workbook(paths['xlsx'])
    assert book.sheetnames == ['Cover', 'Contents', 'Data Dictionary', *SHEETS]
    cover = {
        row[1].value: row[2].value
        for row in book['Cover'].iter_rows(max_col=3)
        if row[1].value is not None
    }
    assert Path(paths['xlsx']).name == 'Cornerstone_EEIO_v1_0_US_2024.xlsx'
    assert cover['Dataset'] == 'US Matrices 2024'
    assert cover['Version'] == '1.0-2026'
    assert cover['DOI'] == 'http://doi.org/10.0/test'
    assert cover['Description'] == 'A test dataset.'
    assert cover['Recommended Citation'] == (
        'Doe, J. (2026). US Matrices. Version 1.0-2026. Cornerstone '
        'Sustainability Data Initiative. http://doi.org/10.0/test'
    )
    assert book['Cover'].cell(11, 3).hyperlink.target == cover['DOI']
    assert book['Cover'].cell(12, 3).hyperlink is None  # the citation is plain text
    assert cover['Date'] == datetime.datetime(2026, 12, 15)
    assert cover['Publisher'] == 'Cornerstone Sustainability Data Initiative'
    assert len(book['Cover']._images) == 1  # the template's logo is kept

    m = pd.read_excel(paths['xlsx'], sheet_name='M', index_col=0)
    assert [str(c) for c in m.columns] == ['211000', '1111A0']
    # The row vector is written as a column: one row per commodity.
    assert [c.value for c in book['n']['A']] == ['sector', '211000', '1111A0']
    assert book['n']['B1'].value == 'Total GHGs'
    # Codes are text, in Text format, and Excel is told not to flag them.
    assert book['M']['B1'].value == '211000'
    assert book['M']['A1'].value == 'gas'  # not the FBS name 'Flowable'
    assert book['M']['B1'].number_format == '@'
    assert book['n']['A2'].number_format == '@'
    with zipfile.ZipFile(paths['xlsx']) as z:
        sheets = [
            z.read(f).decode()
            for f in z.namelist()
            if f.startswith('xl/worksheets/sheet')
        ]
    flagged = sum('numberStoredAsText="1"' in x for x in sheets)
    assert flagged == len(sheets) - 1  # all but the Cover

    assert set(paths) == {'xlsx', 'json', 'parquet'}
    assert Path(paths['parquet']).name == 'Cornerstone_EEIO_v1_0_US.parquet'
    assert set(read_cells(paths['parquet'])['matrix']) == {
        'M',
        'n',
        'q',
        'import_shares',
    }
    assert pq.read_schema(paths['parquet']).metadata is None  # metadata is the json
    text = Path(paths['json']).read_text(encoding='utf-8')
    meta = json.loads(text)
    assert Path(paths['json']).name == 'Cornerstone_EEIO_v1_0_US_metadata.json'
    assert meta['cover']['Dataset'] == 'US Matrices'
    assert 'Description' not in meta['cover']
    assert list(meta['years']) == ['2024']
    assert meta['years']['2024']['file'] == 'Cornerstone_EEIO_v1_0_US_2024.xlsx'
    assert meta['years']['2024']['Dataset'] == 'US Matrices 2024'
    assert meta['years']['2024']['Description'] == cover['Description']
    assert meta['years']['2024']['build']['us_model_git_sha'] == 'a' * 40
    assert meta['years']['2024']['code'] == (
        f'https://github.com/cornerstone-data/bedrock/tree/{"a" * 40}'
    )
    assert 'Shape' not in meta['contents'][0]
    assert set(meta['years']['2024']['shapes']) == {
        o['Sheet'] for o in meta['contents']
    }
    assert (
        meta['dimensions']['commodities_meta']
        if 'commodities_meta' in meta['dimensions']
        else True
    )
    assert [o['Sheet'] for o in meta['contents']] == SHEETS
    assert meta['dimensions']['gases'][0] == {
        'Gas': 'CH4', 'Name': 'Methane', 'Unit': 'kg CO2e'
    }  # fmt: skip
    # Only the link to the code names it.
    text = text.replace(writer.REPO_URL, '')
    assert 'ceda' not in text.lower() and 'bedrock' not in text.lower()


def test_metadata_keeps_every_year(tmp_path: Path) -> None:
    path = str(tmp_path / 'meta.json')
    shared = {'cover': {'Dataset': 'US Matrices'}, 'contents': [{'Sheet': 'A'}]}
    for year in (2024, 2017, 2024):
        entry = {'file': f'f_{year}.xlsx', 'build': {'year': year}}
        writer.write_metadata(path, shared, year, entry)
    meta = json.loads(Path(path).read_text(encoding='utf-8'))
    assert list(meta['years']) == ['2017', '2024']
    assert meta['years']['2017']['file'] == 'f_2017.xlsx'
    assert meta['contents'] == [{'Sheet': 'A'}]


def test_published_text_names_no_internal_tool() -> None:
    texts = [str(v) for v in dictionary_frame().to_numpy().ravel()]
    for obj in release_objects():
        texts += [obj.title, obj.rows, obj.columns, obj.unit, obj.valuation]
        texts += [obj.formula, obj.description]
    for table in writer.REFERENCE_TABLES:
        texts += list(table)
    texts += [str(v) for v in writer.Cover()]
    found = [t for t in texts if 'ceda' in t.lower() or 'bedrock' in t.lower()]
    assert not found, found


def test_dictionary_defines_each_table_field_on_its_sheet() -> None:
    dictionary = dictionary_frame()
    sheets = {'import_shares'} | {table[0] for table in writer.REFERENCE_TABLES}
    assert set(dictionary['Used in']) == sheets
    defined = set(zip(dictionary['Used in'], dictionary['Term']))
    columns = {
        'import_shares': list(release_objects_module.IMPORT_SHARE_COLUMNS),
        'commodities_meta': ['Code', 'Name'],
        'gases': list(GASES['gases'].columns),
        'gwps': ['Flowable', 'Gas', 'GWP100'],
    }
    needed = {(sheet, c) for sheet, cols in columns.items() for c in cols}
    assert needed == defined


def test_indicator_row_is_total_ghgs() -> None:
    assert release_objects_module._sum_gases(M).index.tolist() == ['Total GHGs']


def test_release_reads_the_named_ceda_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[int, str]] = []

    def footprint(year: int, version: str) -> None:
        calls.append((year, version))
        raise RuntimeError('stop')

    monkeypatch.setattr(
        uc, 'get_usa_config', lambda: uc.USAConfig(model_base_year=2017)
    )
    monkeypatch.setattr(eeio_derived, 'derive_consumption_footprint_usa', footprint)
    with pytest.raises(RuntimeError, match='stop'):
        writer.build_release('cfg', 'a' * 40, 'c' * 40)
    assert calls == [(2017, 'c' * 40)]


def test_object_names_are_unique_and_described() -> None:
    objects = release_objects()
    names = [obj.name for obj in objects]
    assert len(names) == len(set(names))
    for obj in objects:
        assert obj.title and obj.unit and obj.description and obj.source
        assert len(obj.name) <= 31  # Excel's sheet-name limit


def test_objects_are_alphabetical_and_by_commodity() -> None:
    objects = release_objects()
    names = [obj.name for obj in objects]
    assert names == sorted(names, key=str.lower)
    assert {'d', 'E', 'e_fd', 'n', 'n_margin', 'q'} <= set(names)
    assert not {'x', 'h', 'c', 'C', 'D', 'N', 'E_h', 'e_h'} & set(names)
    for obj in objects:
        assert 'industry' not in (obj.rows, obj.columns)
        assert '(eq.' not in obj.formula
        if obj.columns == '' or obj.rows == 'indicator':  # a vector
            assert obj.name == obj.name.lower(), obj.name


def test_import_shares_are_sector_country_share(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        eeio_derived, 'derive_ceda_import_shares_usa', lambda *_: SHARES.copy()
    )
    shares = release_objects_module._import_shares(CEDA)
    assert list(shares.columns) == ['Sector', 'Country', 'CountryShare']
    assert shares['Country'].tolist() == ['Canada', 'Mexico']  # total use only
    assert shares['CountryShare'].tolist() == [0.6, 0.4]


def test_unknown_country_code_raises() -> None:
    assert country_name('ROW') == 'Rest of the world'
    with pytest.raises(ValueError, match='XYZ'):
        country_name('XYZ')


def test_q_and_E_come_from_ceda_matrices(monkeypatch: pytest.MonkeyPatch) -> None:
    Adom = pd.DataFrame([[0.1, 0.2], [0.0, 0.3]], index=SECTORS, columns=SECTORS)
    q = pd.Series([10.0, 20.0], index=SECTORS)
    y_nab = q - Adom @ q
    monkeypatch.setattr(release_objects_module, '_Adom', lambda _b: Adom)
    monkeypatch.setattr(
        release_objects_module,
        '_final_demand',
        lambda _b: type('Y', (), {'y_nab': y_nab})(),
    )
    monkeypatch.setattr(release_objects_module, '_B', lambda _b: M)
    pd.testing.assert_series_equal(
        release_objects_module._q(CEDA), q.rename('q'), check_names=False
    )
    E = release_objects_module._E(CEDA)
    assert list(E.loc['CO2']) == pytest.approx([30.0, 80.0])


def test_small_negatives_become_zero_and_large_ones_raise() -> None:
    A = pd.DataFrame([[0.1, -5e-7], [0.0, 0.3]], index=SECTORS, columns=SECTORS)
    out = release_objects_module.zero_small_negatives(A, 1e-6, 'Adom')
    assert out.to_numpy().tolist() == [[0.1, 0.0], [0.0, 0.3]]
    assert A.iloc[0, 1] == -5e-7  # the input is not changed
    with pytest.raises(ValueError, match='Adom has negatives below'):
        release_objects_module.zero_small_negatives(A, 1e-7, 'Adom')


def test_ynab_and_exports_drop_rounding_negatives(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    y = type(
        'Y',
        (),
        {
            'y_nab': pd.Series([10.0, -0.0002], index=SECTORS),
            'y_c_d': pd.Series([10.0003, 0.0], index=SECTORS),
        },
    )()
    monkeypatch.setattr(release_objects_module, '_final_demand', lambda _b: y)
    assert release_objects_module._ynab(CEDA).tolist() == [10.0, 0.0]
    assert release_objects_module._exports(CEDA).tolist() == [0.0, 0.0]


def test_M_within_tolerance_of_ceda_or_raises() -> None:
    check = release_objects_module.check_close_to_ceda
    check(M * (1 + 5e-6), M, 'M')
    with pytest.raises(ValueError, match='M differs from ceda'):
        check(M * (1 + 5e-5), M, 'M')


def test_a_use_without_imports_takes_the_other_uses_factor() -> None:
    industry = pd.DataFrame([[1.0, 2.0]], index=['CO2'], columns=SECTORS)
    final = pd.DataFrame([[1.5, 9.0]], index=['CO2'], columns=SECTORS)
    imported = pd.Series([True, False], index=SECTORS)
    other_imported = pd.Series([True, True], index=SECTORS)
    out = release_objects_module.with_other_use(
        industry, final, imported, other_imported
    )
    assert out.to_numpy()[0].tolist() == [1.0, 9.0]
    assert industry.to_numpy()[0].tolist() == [1.0, 2.0]  # the input is not changed
    neither = pd.Series([False, False], index=SECTORS)
    out = release_objects_module.with_other_use(industry, final, neither, neither)
    assert out.to_numpy()[0].tolist() == [1.0, 2.0]  # no imports at all: kept


def test_n_margin_leaves_out_international_transport_co2(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    codes = pd.Index(['481000', '484000'], name='sector')
    B_usa = pd.DataFrame([[0.5, 1.0], [0.1, 0.0]], index=['CO2', 'CH4'], columns=codes)
    B = B_usa.copy()
    B.iloc[0, 0] = 0.7  # ceda adds 0.2 of international CO2 to air
    zero = pd.DataFrame(0.0, index=codes, columns=codes)
    m = release_objects_module
    monkeypatch.setattr(m, '_B', lambda _b: B)
    monkeypatch.setattr(eeio_derived, 'derive_ceda_B_usa', lambda *_: B_usa)
    monkeypatch.setattr(m, '_Adom', lambda _b: zero)
    monkeypatch.setattr(m, '_Aimp', lambda _b: zero)
    monkeypatch.setattr(m, '_Mimp', lambda _b: B * 0.0)
    A_margin = pd.DataFrame([[0.0, 0.1], [0.0, 0.0]], index=codes, columns=codes)
    monkeypatch.setattr(m, '_A_margin', lambda _b: A_margin)
    # Air's margin factor uses B_USA: 0.6 kg/$, not 0.8, times 0.1.
    assert m._n_margin(CEDA).to_numpy()[0].tolist() == pytest.approx([0.0, 0.06])
    assert m._phi(CEDA).tolist() == pytest.approx([1.0, 1 / 1.1])
    # Any other difference from B_USA raises: CO2 of another commodity, another
    # gas of air, or neither.
    for row, col in [('CO2', '484000'), ('CH4', '481000'), ('CH4', '484000')]:
        bumped = B.to_numpy().copy()
        bumped[B.index.get_loc(row), B.columns.get_loc(col)] += 0.3
        changed = pd.DataFrame(bumped, index=B.index, columns=B.columns)
        monkeypatch.setattr(m, '_B', lambda _b, changed=changed: changed)
        with pytest.raises(ValueError, match='international CO2'):
            m._n_margin(CEDA)


def test_drop_commodities_takes_zero_rows_and_columns_out() -> None:
    codes = pd.Index(['211000', '4200ID'], name='sector')
    A = pd.DataFrame([[0.1, 0.0], [0.0, 0.0]], index=codes, columns=codes)
    L = pd.DataFrame([[1.0 / 0.9, 0.0], [0.0, 1.0]], index=codes, columns=codes)
    shares = pd.DataFrame(
        {'Sector': ['211000'], 'Country': ['Canada'], 'CountryShare': [1.0]}
    )
    out = writer.drop_commodities(
        {
            'A': A,
            'L': L,
            'q': pd.Series([5.0, 0.0], index=codes),
            'phi': pd.Series([0.9, 1.0], index=codes),
            'import_shares': shares,
        }
    )
    assert list(ta.cast(pd.DataFrame, out['A']).columns) == ['211000']
    assert list(ta.cast(pd.DataFrame, out['L']).index) == ['211000']
    assert list(out['q'].index) == ['211000']
    assert list(out['phi'].index) == ['211000']
    assert len(out['import_shares']) == 1


def test_drop_commodities_refuses_nonzero_values() -> None:
    codes = pd.Index(['211000', '4200ID'], name='sector')
    A = pd.DataFrame([[0.1, 0.0], [0.2, 0.0]], index=codes, columns=codes)
    with pytest.raises(ValueError, match='A has nonzero'):
        writer.drop_commodities({'A': A})
    with pytest.raises(ValueError, match='phi has nonzero'):  # it pays a margin
        writer.drop_commodities({'phi': pd.Series([1.0, 0.9], index=codes)})


def test_cover_label_missing_from_template_raises(tmp_path: Path) -> None:
    book = openpyxl.Workbook()
    book.active.title = 'Cover'
    with pytest.raises(ValueError, match='Dataset'):
        writer._fill_cover(book['Cover'], {'Dataset': 'US Matrices 2024'})


def test_final_demand_names_follow_the_notation() -> None:
    names = {obj.name for obj in release_objects()}
    assert {'ydom', 'yimp', 'ynab', 'exports'} <= names
    assert not {'y_c_dom', 'y_c_imp', 'y_nab'} & names
