"""Primary-battery Use pins (#1076): held 335912 dump cells through fit/GRAS.

Synthetic throughout; no extract.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from bedrock.transform.iot import derived_intermediate_and_value_added as diva
from bedrock.transform.iot import nowcast_interior_fit as fi
from bedrock.transform.iot import nowcast_intermediate as ni
from bedrock.transform.iot import nowcast_mask as mask
from bedrock.utils.config.usa_config import get_usa_config
from bedrock.utils.taxonomy.bea.v2017_commodity import USA_2017_COMMODITY_CODES
from bedrock.utils.taxonomy.bea.v2017_industry import USA_2017_INDUSTRY_CODES

BAT = ni.PRIMARY_BATTERY_COMMODITY


def _flag(monkeypatch: pytest.MonkeyPatch, on: bool) -> None:
    config = get_usa_config().model_copy(update={'split_battery_family_on_aies': on})
    monkeypatch.setattr(ni, 'get_usa_config', lambda: config)


def test_no_battery_cell_is_held_with_the_flag_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _flag(monkeypatch, False)
    assert ni.pinned_primary_battery_buyers() == []


def test_the_named_buyers_are_pinned_with_the_flag_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _flag(monkeypatch, True)
    assert ni.pinned_primary_battery_buyers() == list(ni.PRIMARY_BATTERY_BUYERS)


def test_primary_battery_cell_scales_with_buyer_go(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """2017 coefficient held: cell moves with the buyer's GO only."""
    bench = pd.DataFrame(0.0, index=[BAT], columns=['334111', '335912'])
    bench.loc[BAT, '334111'] = 12.0e6
    go = pd.DataFrame(
        {2017: [19_000.0, 2_200.0], 2024: [43_000.0, 4_700.0]},
        index=pd.Index(['334111', '335912'], name='industry'),
    )
    monkeypatch.setattr(ni, 'benchmark_intermediate', lambda: bench)
    monkeypatch.setattr(diva, 'detail_gross_output_panel', lambda ec_adjusted=True: go)
    assert ni.primary_battery_use_cell(2024, '334111') == pytest.approx(
        12.0e6 * 43_000.0 / 19_000.0
    )


def test_pin_writes_only_the_named_battery_cells(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _flag(monkeypatch, True)
    monkeypatch.setattr(
        ni,
        'primary_battery_use_cell',
        lambda year, buyer: {'334111': 7.0, '335912': 9.0}[buyer],
    )
    block = pd.DataFrame(
        1.0, index=[BAT, 'other'], columns=['334111', '335912', '441000']
    )
    out = ni.pin_primary_battery_cells(block, 2024)
    assert out.at[BAT, '334111'] == 7.0
    assert out.at[BAT, '335912'] == 9.0
    assert out.at[BAT, '441000'] == 1.0
    assert out.at['other', '334111'] == 1.0


def test_the_fit_holds_pinned_battery_cells(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rng = np.random.default_rng(7)
    shape = (len(USA_2017_COMMODITY_CODES), len(USA_2017_INDUSTRY_CODES))
    seed = pd.DataFrame(
        np.where(rng.uniform(size=shape) < 0.4, rng.uniform(1, 9, size=shape), 0.0)
        * 1e7,
        index=pd.Index(USA_2017_COMMODITY_CODES, name='commodity'),
        columns=pd.Index(USA_2017_INDUSTRY_CODES, name='industry'),
    )
    pinned = list(ni.PRIMARY_BATTERY_BUYERS)
    seed.loc[[BAT], pinned] = 5e7
    row_t = seed.sum(axis=1) * 1.2
    col_t = seed.sum(axis=0) * 1.2
    monkeypatch.setattr(fi, 'interior_row_targets', lambda year: row_t)
    monkeypatch.setattr(fi, 'interior_column_targets', lambda year: col_t)
    monkeypatch.setattr(ni, 'pinned_primary_battery_buyers', lambda: pinned)
    monkeypatch.setattr(ni, 'pinned_electricity_buyers', lambda year: [])
    monkeypatch.setattr(ni, 'pinned_gas_buyers', lambda: [])

    result = fi.fit_interior(2023, seed=seed)
    assert result.interior.loc[[BAT], pinned].to_numpy() == pytest.approx(
        seed.loc[[BAT], pinned].to_numpy(), rel=1e-12
    )


def test_fixed_value_mask_holds_nonzero_battery_pins(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _flag(monkeypatch, True)
    panel = pd.DataFrame(
        [[12.0, 0.0, 3.0], [1.0, 1.0, 1.0]],
        index=pd.Index([BAT, 'other'], name='commodity'),
        columns=pd.Index(['334111', '335912', '441000'], name='industry'),
    )
    # Own-use cell is zero here on purpose: _hold_nonzero must not fix zeros.
    fixed = mask.fixed_value_mask('use', 2024, panel, pce_constraint='none')
    assert bool(fixed.at[BAT, '334111']) is True
    assert bool(fixed.at[BAT, '335912']) is False
    assert bool(fixed.at[BAT, '441000']) is False
