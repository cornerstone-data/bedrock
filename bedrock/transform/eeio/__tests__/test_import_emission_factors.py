"""Reading ceda's US import emission factors and matrices (#1365), synthetic files."""

from __future__ import annotations

import json
import typing as ta
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from bedrock.transform.eeio import import_emission_factors as ief
from bedrock.transform.eeio.footprint import (
    compute_consumption_footprint,
    compute_footprint_parts,
    compute_M_d,
    compute_M_mi,
    compute_M_with_imports,
)
from bedrock.transform.eeio.import_emission_factors import (
    ImportEmissionFactorError,
    accepted_snapshot_keys,
    build_import_emission_factors,
    build_import_shares,
    build_us_final_demand,
    build_us_matrices,
    check_footprint_against_reference,
    check_M_against_reference,
    check_metadata,
    load_import_emission_factor_files,
)
from bedrock.utils.config.usa_config import USAConfig
from bedrock.utils.emissions.ghg import GHG

YEAR = 2024
#: bedrock's B has its gases in alphabetical order.
GASES: list[str] = sorted(GHG)
SECTORS = ['1111A0', '4200ID', '221100', '42ELEC']
#: ceda drops customs duty and has its own order.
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
    'published_rebuild_max_abs': 5e-15,
    'a_imp_source': 'ceda_A3_port',
    'a_imp_valuation': 'us_port_value',
    'a_dom_source': 'ceda_A1',
    'b_source': 'ceda_B_US',
    'y_domestic_valuation': 'producer',
    'y_imported_valuation': 'us_port_value',
    'footprint_scope': 'M_times_y_c_no_household_direct',
    # Totals of _ceda_final_demand().
    'y_c_domestic_sum': 600.0,
    'y_c_imported_sum': 60.0,
    'y_nab_sum': 720.0,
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
            for gas in GHG
            for sector in CEDA_SECTORS
        ]
    )


def _square(values: list[list[float]]) -> pd.DataFrame:
    idx = pd.Index(CEDA_SECTORS, name='sector')
    return pd.DataFrame(values, index=idx, columns=idx.copy())


def _ceda_matrices() -> dict[str, pd.DataFrame]:
    b = pd.DataFrame(
        [[1.0 + i, 0.5 * i, 2.0] for i in range(len(GHG))],
        index=pd.Index(GHG, name='Flowable'),
        columns=pd.Index(CEDA_SECTORS, name='sector'),
    )
    return {
        'A_imp': _square([[0.01, 0.02, 0.0], [0.03, 0.0, 0.01], [0.0, 0.04, 0.02]]),
        'A_dom': _square([[0.1, 0.05, 0.0], [0.02, 0.2, 0.01], [0.0, -0.01, 0.15]]),
        'B': b,
    }


def _ceda_final_demand() -> dict[str, pd.DataFrame]:
    idx = pd.Index(CEDA_SECTORS, name='sector')
    return {
        'y_c': pd.DataFrame(
            {'domestic': [100.0, 200.0, 300.0], 'imported': [10.0, 20.0, 30.0]},
            index=idx,
        ),
        # y_c domestic plus exports of 120.
        'y_nab': pd.DataFrame({'domestic': [140.0, 230.0, 350.0]}, index=idx),
    }


def _no_domestic() -> pd.DataFrame:
    raise AssertionError('M_d should not be needed')


def _build(table: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame | None]:
    return build_import_emission_factors(
        table, year=YEAR, like=B, domestic=_no_domestic
    )


# --- the factor table ---


def test_matrices_take_the_rows_and_columns_of_b() -> None:
    M_m, M_m_fd = _build(_table())
    assert M_m_fd is not None
    for use, M in (('intermediate', M_m), ('final', M_m_fd)):
        pd.testing.assert_index_equal(M.index, B.index)
        pd.testing.assert_index_equal(M.columns, B.columns)
        for gas in GASES:
            for sector in CEDA_SECTORS:
                assert M.loc[gas, sector] == _value(use, gas, sector)
        assert (M['4200ID'] == 0.0).all()


def test_no_final_factors_is_none() -> None:
    assert _build(_table(('intermediate',)))[1] is None


def test_no_intermediate_factors_raises() -> None:
    with pytest.raises(ImportEmissionFactorError, match='no intermediate'):
        _build(_table(('final',)))


def test_missing_gas_takes_the_domestic_row() -> None:
    table = _table()
    table = table[table['Flowable'] != 'CH4']
    M_m, _ = build_import_emission_factors(
        table, year=YEAR, like=B, domestic=lambda: B * 7.0
    )
    pd.testing.assert_index_equal(M_m.index, B.index)
    assert (M_m.loc['CH4'] == 7.0).all()
    assert M_m.loc['SF6', '42ELEC'] == _value('intermediate', 'SF6', '42ELEC')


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
    with pytest.raises(ImportEmissionFactorError, match='CO2 in 42ELEC'):
        _build(table)


def test_missing_cell_raises() -> None:
    with pytest.raises(ImportEmissionFactorError, match='CO2 in 42ELEC'):
        _build(_table().iloc[1:])


# --- the metadata ---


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
        ('a_imp_source', 'bedrock_Aimp'),
        ('a_imp_valuation', 'exporter_value'),
        ('a_dom_source', 'bedrock_Adom'),
        ('b_source', 'bedrock_B'),
        ('published_rebuild_max_abs', 1e-6),
        ('published_rebuild_max_abs', None),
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


@pytest.mark.parametrize('field', ['gwp_basis', 'b_source'])
def test_missing_metadata_key_raises(field: str) -> None:
    metadata = {k: v for k, v in METADATA.items() if k != field}
    with pytest.raises(ImportEmissionFactorError, match=field):
        _check(metadata)


# --- ceda's US matrices ---


def test_us_matrices_take_bedrock_labels_and_zero_customs_duty() -> None:
    raw = _ceda_matrices()
    A_imp, A_dom, B_ceda = build_us_matrices(raw, B)
    for A, key in ((A_imp, 'A_imp'), (A_dom, 'A_dom')):
        assert list(A.index) == list(A.columns) == SECTORS
        assert (A.loc['4200ID'] == 0.0).all() and (A['4200ID'] == 0.0).all()
        assert A.loc['221100', '42ELEC'] == raw[key].loc['221100', '42ELEC']
    pd.testing.assert_index_equal(B_ceda.index, B.index)
    pd.testing.assert_index_equal(B_ceda.columns, B.columns)
    assert B_ceda.loc['N2O', '221100'] == raw['B'].loc['N2O', '221100']
    assert (B_ceda['4200ID'] == 0.0).all()


@pytest.mark.parametrize('key', ['A_imp', 'A_dom'])
def test_us_matrix_missing_sector_raises(key: str) -> None:
    raw = _ceda_matrices()
    raw[key] = raw[key].drop(index='221100', columns='221100')
    with pytest.raises(ImportEmissionFactorError, match="missing .*'221100'"):
        build_us_matrices(raw, B)


def test_us_matrix_axis_names_are_checked() -> None:
    raw = _ceda_matrices()
    raw['A_dom'].columns.name = 'commodity'
    with pytest.raises(ImportEmissionFactorError, match='US_domestic_A axes'):
        build_us_matrices(raw, B)


def test_us_matrix_rows_must_match_columns() -> None:
    raw = _ceda_matrices()
    raw['A_imp'] = raw['A_imp'].iloc[::-1]
    with pytest.raises(ImportEmissionFactorError, match='rows and columns differ'):
        build_us_matrices(raw, B)


def test_us_import_a_cannot_be_negative() -> None:
    raw = _ceda_matrices()
    raw['A_imp'].iloc[0, 0] = -0.01
    with pytest.raises(ImportEmissionFactorError, match='negative'):
        build_us_matrices(raw, B)


def test_us_b_needs_every_gas() -> None:
    raw = _ceda_matrices()
    raw['B'] = raw['B'].drop(index='NF3')
    with pytest.raises(ImportEmissionFactorError, match='US_B gases'):
        build_us_matrices(raw, B)


def test_us_b_non_finite_raises() -> None:
    raw = _ceda_matrices()
    raw['B'].loc['SF6', '1111A0'] = np.nan
    with pytest.raises(ImportEmissionFactorError, match='SF6 in 1111A0'):
        build_us_matrices(raw, B)


# --- rebuilding M ---


def _read(table: pd.DataFrame | None = None) -> ta.Any:
    """ceda's US matrices with the factors, as the derive functions pair them."""
    us = build_us_matrices(_ceda_matrices(), B)
    factors = build_import_emission_factors(
        _table() if table is None else table,
        year=YEAR,
        like=B,
        domestic=lambda: compute_M_d(B=us.B, A_d=us.A_dom),
    )
    return ta.cast(ta.Any, SimpleNamespace(**us._asdict(), M_m=factors.M_m))


def _reference(M: pd.DataFrame) -> pd.DataFrame:
    long = M.drop(columns='4200ID').stack().reset_index()
    long.columns = ['Flowable', 'Sector', 'FlowAmount']
    footprint = long.assign(kind='usa_consumption_footprint', FlowAmount=1.0)
    return pd.concat([long.assign(kind='usa_M'), footprint], ignore_index=True)


def _bump(M: pd.DataFrame, gas: str, sector: str, delta: float) -> pd.DataFrame:
    step = pd.DataFrame(0.0, index=M.index, columns=M.columns)
    step.loc[gas, sector] = delta
    return M + step


def test_rebuild_m_is_domestic_plus_imported() -> None:
    factors = _read()
    M = compute_M_with_imports(
        B=factors.B, M_m=factors.M_m, A_m=factors.A_imp, A_d=factors.A_dom
    )
    L = np.linalg.inv(np.eye(len(SECTORS)) - factors.A_dom.to_numpy())
    expected = (factors.B.to_numpy() + factors.M_m.to_numpy() @ factors.A_imp) @ L
    np.testing.assert_allclose(M.to_numpy(), expected.to_numpy(), rtol=1e-14)
    assert (M['4200ID'] == 0.0).all()
    assert check_M_against_reference(M, _reference(M)) == 0.0


def test_reference_gap_names_gas_and_sector() -> None:
    factors = _read()
    M = compute_M_with_imports(
        B=factors.B, M_m=factors.M_m, A_m=factors.A_imp, A_d=factors.A_dom
    )
    off = _bump(M, 'HFCs', '221100', 1e-6)
    with pytest.raises(ImportEmissionFactorError, match=r'HFCs: 1 sectors.*221100'):
        check_M_against_reference(M, _reference(off))


def test_reference_within_tolerance_passes() -> None:
    factors = _read()
    M = compute_M_with_imports(
        B=factors.B, M_m=factors.M_m, A_m=factors.A_imp, A_d=factors.A_dom
    )
    off = _bump(M, 'CO2', '42ELEC', 1e-12)
    assert check_M_against_reference(M, _reference(off)) <= 1e-10


def test_reference_missing_sector_raises() -> None:
    factors = _read()
    M = compute_M_with_imports(
        B=factors.B, M_m=factors.M_m, A_m=factors.A_imp, A_d=factors.A_dom
    )
    reference = _reference(M)
    with pytest.raises(ImportEmissionFactorError, match="reference usa_M.*'42ELEC'"):
        check_M_against_reference(M, reference[reference['Sector'] != '42ELEC'])


def test_missing_gas_falls_back_to_ceda_domestic_m() -> None:
    table = _table()
    factors = _read(table[table['Flowable'] != 'NF3'])
    L = np.linalg.inv(np.eye(len(SECTORS)) - factors.A_dom.to_numpy())
    expected = np.asarray(factors.B.loc['NF3'], dtype=float) @ L
    np.testing.assert_allclose(
        np.asarray(factors.M_m.loc['NF3'], dtype=float), expected
    )


# --- final demand and the footprint ---


def test_final_demand_takes_the_columns_of_b() -> None:
    y = build_us_final_demand(_ceda_final_demand(), METADATA, B)
    for vector in y:
        assert list(vector.index) == SECTORS
        assert vector['4200ID'] == 0.0
    assert y.y_c_d['221100'] == 200.0
    assert y.y_c_m['42ELEC'] == 10.0
    assert y.y_nab['1111A0'] == 350.0


def test_final_demand_total_must_match_metadata() -> None:
    raw = _ceda_final_demand()
    raw['y_c'].loc['221100', 'imported'] = 21.0
    with pytest.raises(ImportEmissionFactorError, match='US_y_c imported sums to 61'):
        build_us_final_demand(raw, METADATA, B)


def test_final_demand_columns_are_checked() -> None:
    raw = _ceda_final_demand()
    raw['y_nab'] = raw['y_nab'].assign(imported=0.0)
    with pytest.raises(ImportEmissionFactorError, match='US_y_nab has columns'):
        build_us_final_demand(raw, METADATA, B)


def test_final_demand_sectors_are_checked() -> None:
    raw = _ceda_final_demand()
    raw['y_c'] = raw['y_c'].drop(index='221100')
    with pytest.raises(ImportEmissionFactorError, match="US_y_c.*'221100'"):
        build_us_final_demand(raw, METADATA, B)


def _footprint() -> tuple[pd.Series[float], ta.Any]:
    factors = _read()
    M = compute_M_with_imports(
        B=factors.B, M_m=factors.M_m, A_m=factors.A_imp, A_d=factors.A_dom
    )
    M_m_fd = build_import_emission_factors(
        _table(), year=YEAR, like=B, domestic=_no_domestic
    ).M_m_fd
    assert M_m_fd is not None
    y = build_us_final_demand(_ceda_final_demand(), METADATA, B)
    parts = compute_footprint_parts(
        M_d=compute_M_d(B=factors.B, A_d=factors.A_dom),
        M_mi=compute_M_mi(M_m=factors.M_m, A_m=factors.A_imp, A_d=factors.A_dom),
        M_m_fd=M_m_fd,
        y_d=y.y_c_d,
        y_m=y.y_c_m,
    )
    return compute_consumption_footprint(parts), (M, M_m_fd, y)


def _footprint_reference(footprint: pd.Series[float]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            'kind': 'usa_consumption_footprint',
            'Sector': np.nan,
            'Flowable': footprint.index,
            'FlowAmount': footprint.to_numpy(),
        }
    )


def test_footprint_is_m_y_domestic_plus_final_factors_y_imported() -> None:
    footprint, (M, M_m_fd, y) = _footprint()
    expected = np.asarray(M, dtype=float) @ np.asarray(
        y.y_c_d, dtype=float
    ) + np.asarray(M_m_fd, dtype=float) @ np.asarray(y.y_c_m, dtype=float)
    np.testing.assert_allclose(np.asarray(footprint, dtype=float), expected)
    assert check_footprint_against_reference(
        footprint, _footprint_reference(footprint)
    ) == pytest.approx(0.0)


def test_footprint_gap_names_the_gas() -> None:
    footprint, _ = _footprint()
    off = footprint.copy()
    off['N2O'] *= 1.001
    with pytest.raises(ImportEmissionFactorError, match=r'N2O .*\(9\.99e-04\)'):
        check_footprint_against_reference(footprint, _footprint_reference(off))


def test_footprint_needs_every_gas() -> None:
    footprint, _ = _footprint()
    reference = _footprint_reference(footprint.drop('SF6'))
    with pytest.raises(ImportEmissionFactorError, match='reference footprint gases'):
        check_footprint_against_reference(footprint, reference)


# --- the files ---


@pytest.fixture
def local_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(ief, 'local_extract_input_dir', lambda *_: str(tmp_path))
    monkeypatch.setattr(ief, 'download_gcs_file_if_not_exists', lambda *_: None)
    return tmp_path


def _shares() -> pd.DataFrame:
    rows = [
        ('221100', 'CAN', 'intermediate', 60.0, 0.6),
        ('221100', 'MEX', 'intermediate', 40.0, 0.4),
        ('221100', 'CAN', 'final', 5.0, 1.0),
        ('221100', 'CAN', 'total', 65.0, 0.65),
        ('221100', 'MEX', 'total', 35.0, 0.35),
    ]
    return pd.DataFrame(
        [
            {
                'Sector': s,
                'Country': c,
                'Use': u,
                'Year': YEAR,
                'ImportValue': v,
                'CountryShare': sh,
            }
            for s, c, u, v, sh in rows
        ]
    )


def test_import_shares_are_checked_and_sorted() -> None:
    out = build_import_shares(_shares().iloc[::-1], year=YEAR, like=B)
    assert out[['Use', 'Country']].iloc[0].tolist() == ['final', 'CAN']
    assert len(out) == 5


@pytest.mark.parametrize(
    'change, message',
    [
        (lambda t: t.assign(Year=YEAR - 1), 'Year'),
        (lambda t: t.assign(Use='other'), 'Use'),
        (lambda t: t.assign(Sector='999999'), 'outside the model'),
        (lambda t: t.assign(CountryShare=0.5), 'do not sum to 1'),
        (lambda t: t.assign(ImportValue=-1.0), 'negative'),
        (lambda t: pd.concat([t, t.iloc[:1]]), 'repeat'),
        (lambda t: t.drop(columns='Country'), 'missing columns'),
    ],
)
def test_import_shares_problems_raise(
    change: ta.Callable[[pd.DataFrame], pd.DataFrame], message: str
) -> None:
    with pytest.raises(ImportEmissionFactorError, match=message):
        build_import_shares(change(_shares()), year=YEAR, like=B)


def _write_files(folder: Path) -> pd.DataFrame:
    tag = f'{YEAR}_abc1234'
    table = _table()
    # All-digit codes must stay text.
    table = table[table['Sector'] == '221100'].reset_index(drop=True)
    table.to_csv(folder / f'US_import_emission_factors_{tag}.csv', index=False)
    (folder / f'US_import_emission_factors_{tag}_metadata.json').write_text(
        json.dumps(METADATA), encoding='utf-8'
    )
    for key, stem in ief.MATRIX_STEMS.items():
        _ceda_matrices()[key].to_parquet(folder / f'{stem}_{tag}.parquet')
    for key, (stem, _) in ief.FINAL_DEMAND_STEMS.items():
        _ceda_final_demand()[key].to_parquet(folder / f'{stem}_{tag}.parquet')
    table.to_csv(
        folder / f'US_import_emission_factors_reference_{tag}.csv', index=False
    )
    _shares().to_csv(folder / f'US_import_shares_{tag}.csv', index=False)
    return table


def test_load_files(local_files: Path) -> None:
    table = _write_files(local_files)
    files = load_import_emission_factor_files(YEAR, 'abc1234')
    pd.testing.assert_frame_equal(files.table, table)
    assert files.metadata == METADATA
    for key, frame in _ceda_matrices().items():
        pd.testing.assert_frame_equal(files.matrices[key], frame)
    for key, frame in _ceda_final_demand().items():
        pd.testing.assert_frame_equal(files.final_demand[key], frame)
    assert files.reference['Sector'].tolist() == table['Sector'].tolist()
    # All-digit codes stay text.
    assert files.import_shares['Sector'].tolist() == _shares()['Sector'].tolist()


@pytest.mark.parametrize(
    'missing',
    ['US_domestic_A', 'US_y_nab', 'US_import_shares', 'reference', 'metadata'],
)
def test_missing_file_raises(local_files: Path, missing: str) -> None:
    _write_files(local_files)
    for path in local_files.iterdir():
        if missing in path.name:
            path.unlink()
    with pytest.raises(FileNotFoundError, match='ceda version'):
        load_import_emission_factor_files(YEAR, 'abc1234')


def test_ceda_files_need_the_config_year(monkeypatch: pytest.MonkeyPatch) -> None:
    from bedrock.transform.eeio import derived  # noqa: PLC0415

    config = USAConfig(model_base_year=2023)
    monkeypatch.setattr(
        'bedrock.utils.config.usa_config.get_usa_config', lambda: config
    )
    with pytest.raises(ValueError, match=f'model_base_year {YEAR}'):
        derived._ceda_us_files(YEAR, 'abc1234')
