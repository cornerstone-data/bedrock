"""The GWP of each flowable in the GHG FBS, and the gas row it is summed into."""

from __future__ import annotations

import pandas as pd
import pytest

from bedrock.transform.allocation import derived as ad
from bedrock.transform.allocation.derived import load_ghg_flowable_gwps

FBS = pd.DataFrame(
    {
        'Flowable': ['CO2', 'CH4_fossil', 'CH4_non_fossil', 'HFC-134a', 'HFCs'],
        'SectorProducedBy': ['1111A0'] * 5,
        'FlowAmount': [10.0, 1.0, 1.0, 1.0, 5.0],
    }
)


def test_each_flowable_has_its_gas_and_gwp(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ad, '_load_ghg_fbs_by_flowable', lambda: FBS.copy())
    gwps = load_ghg_flowable_gwps().set_index('Flowable')
    assert list(gwps.loc['CH4_fossil']) == ['CH4', 29.8]
    assert list(gwps.loc['CH4_non_fossil']) == ['CH4', 27.0]
    assert gwps.loc['HFC-134a', 'Gas'] == 'HFCs'
    assert gwps.loc['HFCs', 'GWP100'] == 1  # a basket already in kg CO2e
    assert list(gwps.loc['CO2']) == ['CO2', 1]


def test_e_uses_the_same_gwps(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ad, '_load_ghg_fbs_by_flowable', lambda: FBS.copy())
    ad._load_E_by_gas_and_sector_for_config.cache_clear()
    try:
        E = ad._load_E_by_gas_and_sector()
        assert E.loc['CH4', '1111A0'] == pytest.approx(29.8 + 27.0)
        assert E.loc['HFCs', '1111A0'] == pytest.approx(1530 + 5.0)
        assert E.loc['CO2', '1111A0'] == pytest.approx(10.0)
    finally:
        ad._load_E_by_gas_and_sector_for_config.cache_clear()
