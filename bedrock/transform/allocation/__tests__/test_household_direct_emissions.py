"""Households' direct emissions (F01000) read from the GHG FBS, kept out of E."""

from __future__ import annotations

import pandas as pd
import pytest

from bedrock.transform.allocation import derived as ad
from bedrock.transform.allocation.derived import (
    load_E_from_flowsa,
    load_household_direct_emissions,
)
from bedrock.utils.config import usa_config as uc

E_ALL = pd.DataFrame(
    {'1111A0': [1.0, 10.0], 'F01000': [5.0, 1300.0]},
    index=pd.Index(['CH4', 'CO2'], name='Flowable'),
)


@pytest.fixture
def fbs(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ad, '_load_E_by_gas_and_sector', lambda: E_ALL.copy())


def test_household_emissions_are_the_f01000_column(fbs: None) -> None:
    e_h = load_household_direct_emissions()
    assert e_h.to_dict() == {'CH4': 5.0, 'CO2': 1300.0}
    assert e_h.name == 'F01000'


def test_industry_e_still_leaves_households_out(
    fbs: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = uc.USAConfig()
    monkeypatch.setattr(ad, 'get_usa_config', lambda: cfg)
    E = load_E_from_flowsa()
    assert 'F01000' not in E.columns
    assert E['1111A0'].to_dict() == {'CH4': 1.0, 'CO2': 10.0}
    assert float(E.to_numpy().sum()) == pytest.approx(11.0)


def test_no_household_column_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        ad, '_load_E_by_gas_and_sector', lambda: E_ALL.drop(columns='F01000')
    )
    with pytest.raises(ValueError, match='no F01000'):
        load_household_direct_emissions()


def test_emissions_on_another_final_demand_column_raise(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    E = E_ALL.assign(F06C00=[0.0, 2e9], F02E00=[0.0, 0.0])
    monkeypatch.setattr(ad, '_load_E_by_gas_and_sector', lambda: E.copy())
    with pytest.raises(ValueError, match='F06C00'):
        load_household_direct_emissions()


def test_e_by_gas_and_sector_is_cached_per_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A config switch must not reuse E mapped under the previous config."""
    cfg = uc.USAConfig()
    monkeypatch.setattr(ad, 'get_usa_config', lambda: cfg)

    def _fbs() -> pd.DataFrame:
        sector = '221110' if cfg.implement_electricity_disaggregation else '221100'
        return pd.DataFrame(
            {
                'Flowable': ['Carbon dioxide'],
                'SectorProducedBy': [sector],
                'FlowAmount': [1.0],
            }
        )

    monkeypatch.setattr(ad, '_load_ghg_fbs_by_flowable', _fbs)
    ad._load_E_by_gas_and_sector_for_config.cache_clear()
    try:
        cfg.implement_electricity_disaggregation = False
        assert list(ad._load_E_by_gas_and_sector().columns) == ['221100']
        cfg.implement_electricity_disaggregation = True
        assert list(ad._load_E_by_gas_and_sector().columns) == ['221110']
    finally:
        ad._load_E_by_gas_and_sector_for_config.cache_clear()
