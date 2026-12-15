"""The release files from a small made-up release: workbook, parquet, json."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from bedrock.publish.excel import writer as excel_writer
from bedrock.publish.release import writer
from bedrock.publish.release.objects import ReleaseObject, release_objects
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
        'Sector': ['211000', '211000'],
        'Country': ['CAN', 'MEX'],
        'Use': ['total', 'total'],
        'Year': [2024, 2024],
        'ImportValue': [6.0, 4.0],
        'CountryShare': [0.6, 0.4],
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
        {'release': 'Cornerstone_USA_2024_abcdef1', 'year': 2024},
        objects,
        {obj.name: obj.getter() for obj in objects},
    )


def test_long_table_drops_zeros_and_keeps_codes_as_text() -> None:
    long = writer.long_table(_release())
    assert list(long.columns) == list(writer.LONG_COLUMNS)
    m = long[long['object'] == 'M']
    assert len(m) == 3  # the zero CH4 cell is left out
    assert ('CO2', '211000', 3.0) in set(
        m[['row', 'column', 'value']].itertuples(index=False, name=None)
    )
    q = long[long['object'] == 'q']
    assert q[['row', 'column', 'value']].values.tolist() == [['211000', '', 10.0]]


def test_import_shares_become_shares_and_values() -> None:
    long = writer.long_table(_release())
    shares = long[long['object'] == 'import_shares']
    values = long[long['object'] == 'import_values']
    assert shares['value'].tolist() == [0.6, 0.4]
    assert values['value'].tolist() == [6.0, 4.0]
    assert set(shares['use']) == {'total'}
    assert set(long.loc[long['object'] == 'M', 'use']) == {''}


def test_metadata_has_every_field_and_shape() -> None:
    meta = writer.metadata_frame(_release())
    assert meta['name'].tolist() == ['M', 'q', 'import_shares']
    assert meta['shape'].tolist() == ['2 x 2', '2', '2 x 6']
    assert set(writer.METADATA_FIELDS) <= set(meta.columns)


def test_write_release(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        writer,
        '_dimensions',
        lambda: {'flows': pd.DataFrame({'Flowable': ['CH4', 'CO2']})},
    )
    monkeypatch.setattr(
        excel_writer,
        '_build_config_summary_df',
        lambda _: pd.DataFrame({'config_field': ['a'], 'value': [1]}),
    )
    release = _release()
    paths = writer.write_release(release, str(tmp_path), config_name='cfg')

    sheets = pd.read_excel(paths['xlsx'], sheet_name=None, index_col=None)
    assert list(sheets)[:3] == ['M', 'q', 'import_shares']
    assert {'metadata', 'release_info', 'flows', 'config_summary'} <= set(sheets)
    m = pd.read_excel(paths['xlsx'], sheet_name='M', index_col=0)
    assert [str(c) for c in m.columns] == ['211000', '1111A0']

    pd.testing.assert_frame_equal(
        pd.read_parquet(paths['parquet']), writer.long_table(release)
    )
    meta = json.loads(Path(paths['json']).read_text(encoding='utf-8'))
    assert meta['release']['year'] == 2024
    assert [o['name'] for o in meta['objects']] == ['M', 'q', 'import_shares']
    assert meta['dimensions']['flows'] == [{'Flowable': 'CH4'}, {'Flowable': 'CO2'}]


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
