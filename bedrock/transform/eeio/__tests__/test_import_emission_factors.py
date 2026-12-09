"""Reading ceda's US import emission factors (#1365), on synthetic files."""

from __future__ import annotations

import json
import typing as ta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from bedrock.transform.eeio import import_emission_factors as ief
from bedrock.transform.eeio.import_emission_factors import (
    ImportEmissionFactorError,
    ImportEmissionFactors,
    accepted_snapshot_keys,
    build_import_emission_factors,
    check_metadata,
    load_import_emission_factor_files,
)
from bedrock.utils.config.usa_config import USAConfig
from bedrock.utils.emissions.ghg import GHG

YEAR = 2024
GASES: list[str] = list(GHG)
SECTORS = ['1111A0', '4200ID', '221100', '42ELEC']
#: ceda drops customs duty.
CEDA_SECTORS = ['42ELEC', '221100', '1111A0']
B = pd.DataFrame(
    1.0,
    index=pd.Index(GASES, name='Flowable'),
    columns=pd.Index(SECTORS, name='sector'),
)
KEY = 'a' * 40
KEYS = accepted_snapshot_keys(KEY, '2026_usa_cornerstone_v1_0', YEAR, YEAR)
METADATA: dict[str, ta.Any] = {
    'ceda_sha': 'abc1234',
    'bedrock_snapshot_key': f'{KEY}_2026_usa_cornerstone_v1_0_{YEAR}',
    'gwp_basis': 'AR6',
    'dollar_year': YEAR,
    'valuation': 'us_port_value',
    'build_check_passed': True,
}


def _value(use: str, gas: str, sector: str) -> float:
    base = 100.0 if use == 'final' else 0.0
    return base + 10.0 * GASES.index(gas) + CEDA_SECTORS.index(sector)


def _table(uses: tuple[str, ...] = ('intermediate', 'final')) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                'Sector': sector,
                'Flowable': gas,
                'Context': 'emission/air',
                'Unit': 'kg CO2e',
                'FlowAmount': _value(use, gas, sector),
                'Use': use,
                'Year': YEAR,
                'ReferenceCurrency': 'USD',
                'PriceType': 'producer',
            }
            for use in uses
            for gas in reversed(GASES)
            for sector in CEDA_SECTORS
        ]
    )


def _no_domestic() -> pd.DataFrame:
    raise AssertionError('M_d should not be needed')


def _build(table: pd.DataFrame) -> ImportEmissionFactors:
    return build_import_emission_factors(
        table, year=YEAR, like=B, domestic=_no_domestic
    )


def test_matrices_take_the_rows_and_columns_of_b() -> None:
    factors = _build(_table())
    assert factors.M_m_fd is not None
    for use, M in (('intermediate', factors.M_m), ('final', factors.M_m_fd)):
        pd.testing.assert_index_equal(M.index, B.index)
        pd.testing.assert_index_equal(M.columns, B.columns)
        for gas in GASES:
            for sector in CEDA_SECTORS:
                assert M.loc[gas, sector] == _value(use, gas, sector)
        assert (M['4200ID'] == 0.0).all()


def test_no_final_factors_is_none() -> None:
    assert _build(_table(('intermediate',))).M_m_fd is None


def test_no_intermediate_factors_raises() -> None:
    with pytest.raises(ImportEmissionFactorError, match='no intermediate'):
        _build(_table(('final',)))


def test_missing_gas_takes_the_domestic_row() -> None:
    table = _table()
    table = table[table['Flowable'] != 'CH4']
    M = build_import_emission_factors(
        table, year=YEAR, like=B, domestic=lambda: B * 7.0
    ).M_m
    pd.testing.assert_index_equal(M.index, B.index)
    assert (M.loc['CH4'] == 7.0).all()
    assert M.loc['SF6', '42ELEC'] == _value('intermediate', 'SF6', '42ELEC')


@pytest.mark.parametrize(
    ('column', 'value'),
    [
        ('Flowable', 'CFCs'),
        ('Use', 'export'),
        ('Unit', 'kg'),
        ('Year', 2017),
        ('ReferenceCurrency', 'EUR'),
        ('PriceType', 'purchaser'),
    ],
)
def test_wrong_label_raises(column: str, value: object) -> None:
    table = _table()
    table[column] = table[column].astype(object)
    table.loc[0, column] = value  # type: ignore[call-overload]
    with pytest.raises(ImportEmissionFactorError, match=f'{column} has .*{value}'):
        _build(table)


def test_missing_column_raises() -> None:
    with pytest.raises(ImportEmissionFactorError, match='PriceType'):
        _build(_table().drop(columns='PriceType'))


def test_missing_sector_raises() -> None:
    table = _table()
    with pytest.raises(ImportEmissionFactorError, match="missing .*'42ELEC'"):
        _build(table[table['Sector'] != '42ELEC'])


def test_unknown_sector_raises() -> None:
    table = _table()
    table['Sector'] = table['Sector'].replace({'221100': '221110'})
    with pytest.raises(ImportEmissionFactorError, match="not in the model .*'221110'"):
        _build(table)


def test_repeated_row_raises() -> None:
    table = _table()
    with pytest.raises(ImportEmissionFactorError, match='1 repeated'):
        _build(pd.concat([table, table.head(1)]))


@pytest.mark.parametrize('value', [np.nan, np.inf])
def test_non_finite_value_raises(value: float) -> None:
    table = _table()
    table.loc[0, 'FlowAmount'] = value
    with pytest.raises(ImportEmissionFactorError, match='NF3 in 42ELEC'):
        _build(table)


def test_missing_cell_raises() -> None:
    with pytest.raises(ImportEmissionFactorError, match='NF3 in 42ELEC'):
        _build(_table().iloc[1:])


def _check(metadata: dict[str, ta.Any]) -> None:
    check_metadata(
        metadata, version='abc1234', snapshot_keys=KEYS, gwp_basis='AR6', year=YEAR
    )


@pytest.mark.parametrize('key', sorted(KEYS))
def test_matching_metadata_passes(key: str) -> None:
    _check({**METADATA, 'bedrock_snapshot_key': key})


@pytest.mark.parametrize(
    ('field', 'value'),
    [
        ('ceda_sha', 'def5678'),
        ('gwp_basis', 'AR5'),
        ('dollar_year', 2017),
        ('valuation', 'customs_value'),
        ('build_check_passed', False),
    ],
)
def test_wrong_metadata_raises(field: str, value: object) -> None:
    with pytest.raises(ImportEmissionFactorError, match=field):
        _check({**METADATA, field: value})


@pytest.mark.parametrize(
    'key',
    [
        'b' * 40,
        f'{"b" * 40}_2026_usa_cornerstone_v1_0_2024',
        f'{KEY}_2026_usa_cornerstone_v1_0_2023',
        f'{KEY}_2025_usa_cornerstone_v0_5_2024',
    ],
)
def test_other_snapshot_raises(key: str) -> None:
    with pytest.raises(ImportEmissionFactorError, match='new ceda build'):
        _check({**METADATA, 'bedrock_snapshot_key': key})


def test_bare_key_covers_its_own_year_only() -> None:
    assert KEY not in accepted_snapshot_keys(KEY, 'config', 2023, 2024)


def test_missing_metadata_key_raises() -> None:
    metadata = {k: v for k, v in METADATA.items() if k != 'gwp_basis'}
    with pytest.raises(ImportEmissionFactorError, match='gwp_basis'):
        _check(metadata)


@pytest.fixture
def local_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(ief, 'local_extract_input_dir', lambda *_: str(tmp_path))
    monkeypatch.setattr(ief, 'download_gcs_file_if_not_exists', lambda *_: None)
    return tmp_path


def test_load_files(local_files: Path) -> None:
    stem = local_files / f'US_import_emission_factors_{YEAR}_abc1234'
    table = _table()
    # All-digit codes must stay text.
    table = table[table['Sector'] == '221100'].reset_index(drop=True)
    table.to_csv(f'{stem}.csv', index=False)
    Path(f'{stem}_metadata.json').write_text(json.dumps(METADATA), encoding='utf-8')
    loaded, metadata = load_import_emission_factor_files(YEAR, 'abc1234')
    pd.testing.assert_frame_equal(loaded, table)
    assert metadata == METADATA


def test_missing_file_raises(local_files: Path) -> None:
    with pytest.raises(FileNotFoundError, match='import_emission_factors_version'):
        load_import_emission_factor_files(YEAR, 'abc1234')


def test_flag_needs_a_version() -> None:
    with pytest.raises(ValueError, match='import_emission_factors_version'):
        USAConfig(use_import_emission_factors=True)
    assert not USAConfig().use_import_emission_factors
