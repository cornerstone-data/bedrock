"""The release files from a small made-up release: workbook and json."""

from __future__ import annotations

import datetime
import json
import typing as ta
from pathlib import Path

import openpyxl
import pandas as pd
import pytest
from openpyxl.drawing.image import Image
from PIL import Image as PILImage

from bedrock.publish.release import objects as release_objects_module
from bedrock.publish.release import writer
from bedrock.publish.release.countries import country_name
from bedrock.publish.release.dictionary import dictionary_frame
from bedrock.publish.release.objects import ReleaseObject, release_objects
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


def _object(name: str, value: pd.DataFrame | pd.Series) -> ReleaseObject:
    return ReleaseObject(
        name, name.upper(), 'gas', 'commodity', 'u', 'v', 'f', 's', 'd', lambda: value
    )


def _release() -> writer.Release:
    objects = [_object('M', M), _object('q', Q), _object('import_shares', SHARES)]
    return writer.Release(
        'Cornerstone_USA_2024_abcdef1',
        2024,
        {'bedrock_git_sha': 'abcdef1'},
        objects,
        {obj.name: obj.getter() for obj in objects},
    )


FLOWS = {'flows': pd.DataFrame({'Flowable': ['CH4', 'CO2']})}
COVER = writer.Cover(
    '1.0', 'A test dataset.', '10.0/test', date=datetime.date(2026, 12, 15)
)


def test_contents_has_every_sheet_and_shape() -> None:
    contents = writer.contents_frame(_release(), FLOWS)
    assert list(contents.columns) == list(writer.CONTENTS_COLUMNS)
    assert contents['Sheet'].tolist() == ['M', 'q', 'import_shares', 'flows']
    assert contents['Shape'].tolist() == ['2 x 2', '2', '3 x 6', '2 x 1']


def _template(path: Path) -> str:
    """A small stand-in for the Drive template: a logo and the Cover labels."""

    book = openpyxl.Workbook()
    ws = book.active
    ws.title = 'Cover'
    logo = path / 'logo.png'
    PILImage.new('RGB', (4, 4)).save(logo)
    ws.add_image(Image(str(logo)), 'A1')
    labels = ['Dataset', 'Version', 'Description', 'Date', 'Authors', 'Publisher']
    for row, label in enumerate([*labels, 'DOI'], start=5):
        ws.cell(row, 2, label)
    ws.cell(10, 3, 'Cornerstone Sustainability Data Initiative')
    book.save(path / 'template.xlsx')
    return str(path / 'template.xlsx')


def test_write_release(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(writer, '_dimensions', lambda: FLOWS)
    paths = writer.write_release(
        _release(), COVER, str(tmp_path), template_path=_template(tmp_path)
    )

    book = openpyxl.load_workbook(paths['xlsx'])
    assert book.sheetnames == [
        'Cover', 'Contents', 'Dictionary', 'M', 'q', 'import_shares', 'flows'
    ]  # fmt: skip
    cover = {
        row[1].value: row[2].value
        for row in book['Cover'].iter_rows(max_col=3)
        if row[1].value is not None
    }
    assert cover['Dataset'] == 'US Matrices 2024'
    assert cover['Version'] == '1.0'
    assert cover['DOI'] == '10.0/test'
    assert cover['Date'] == datetime.datetime(2026, 12, 15)
    assert cover['Publisher'] == 'Cornerstone Sustainability Data Initiative'
    assert len(book['Cover']._images) == 1  # the template's logo is kept

    m = pd.read_excel(paths['xlsx'], sheet_name='M', index_col=0)
    assert [str(c) for c in m.columns] == ['211000', '1111A0']

    assert set(paths) == {'xlsx', 'json'}
    meta = json.loads(Path(paths['json']).read_text(encoding='utf-8'))
    assert meta['cover']['Dataset'] == 'US Matrices 2024'
    assert [o['Sheet'] for o in meta['contents']] == [
        'M', 'q', 'import_shares', 'flows'
    ]  # fmt: skip
    assert meta['dimensions']['flows'] == [{'Flowable': 'CH4'}, {'Flowable': 'CO2'}]


def test_dictionary_defines_every_word_the_tables_use() -> None:
    entries = dictionary_frame(2024)['Term']
    terms = set(entries) | {t for entry in entries for t in entry.split(', ')}
    used = set(writer.CONTENTS_COLUMNS) | {
        'Sector', 'Country', 'CountryShare', 'Flowable', 'Gas', 'GWP100',
        'Code', 'Name', 'Context', 'Unit', 'Total GHGs',
    }  # fmt: skip
    for obj in release_objects():
        used |= {obj.unit, obj.valuation, obj.source}
        used |= set(obj.rows.split(' x ')) | set(obj.columns.split(' x '))
    for _, _, rows, _ in writer.REFERENCE_TABLES:
        used.add(rows)
    missing = (used - {''}) - terms
    assert not missing, sorted(missing)


def test_indicator_row_is_total_ghgs() -> None:
    assert release_objects_module._sum_gases(M).index.tolist() == ['Total GHGs']


def test_release_needs_import_emission_factors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(uc, 'get_usa_config', lambda: uc.USAConfig())
    with pytest.raises(ValueError, match='use_import_emission_factors'):
        writer.build_release('cfg', 'a' * 40)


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
        eeio_derived, 'derive_ceda_import_shares_usa', lambda: SHARES.copy()
    )
    shares = release_objects_module._import_shares()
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
    monkeypatch.setattr(release_objects_module, '_Adom', lambda: Adom)
    monkeypatch.setattr(
        release_objects_module,
        '_final_demand',
        lambda: type('Y', (), {'y_nab': y_nab})(),
    )
    monkeypatch.setattr(release_objects_module, '_B', lambda: M)
    pd.testing.assert_series_equal(
        release_objects_module._q(), q.rename('q'), check_names=False
    )
    E = release_objects_module._E()
    assert list(E.loc['CO2']) == pytest.approx([30.0, 80.0])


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
            'import_shares': shares,
        }
    )
    assert list(ta.cast(pd.DataFrame, out['A']).columns) == ['211000']
    assert list(ta.cast(pd.DataFrame, out['L']).index) == ['211000']
    assert list(out['q'].index) == ['211000']
    assert len(out['import_shares']) == 1


def test_drop_commodities_refuses_nonzero_values() -> None:
    codes = pd.Index(['211000', '4200ID'], name='sector')
    A = pd.DataFrame([[0.1, 0.0], [0.2, 0.0]], index=codes, columns=codes)
    with pytest.raises(ValueError, match='A has nonzero'):
        writer.drop_commodities({'A': A})


def test_cover_label_missing_from_template_raises(tmp_path: Path) -> None:
    book = openpyxl.Workbook()
    book.active.title = 'Cover'
    with pytest.raises(ValueError, match='Dataset'):
        writer._fill_cover(book['Cover'], {'Dataset': 'US Matrices 2024'})
