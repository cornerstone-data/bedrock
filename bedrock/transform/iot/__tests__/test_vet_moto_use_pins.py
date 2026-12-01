"""Vet + motorcycle Use pins (#1334): held cells through fit/GRAS.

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

MOTO = ni.MOTORCYCLE_INDUSTRY
VET_ROW = ni.VET_PET_FOOD_COMMODITY
VET_COL = ni.VET_INDUSTRY


def _flags(
    monkeypatch: pytest.MonkeyPatch, *, moto: bool = False, vet: bool = False
) -> None:
    config = get_usa_config().model_copy(
        update={
            'pin_motorcycle_own_use': moto,
            'pin_vet_pet_food_cell': vet,
        }
    )
    monkeypatch.setattr(ni, 'get_usa_config', lambda: config)


def test_no_moto_or_vet_cell_is_held_with_the_flags_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _flags(monkeypatch, moto=False, vet=False)
    assert ni.pin_motorcycle_own_use_active() is False
    assert ni.pin_vet_pet_food_active() is False


def test_moto_and_vet_activate_only_their_own_flags(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _flags(monkeypatch, moto=True, vet=False)
    assert ni.pin_motorcycle_own_use_active() is True
    assert ni.pin_vet_pet_food_active() is False
    _flags(monkeypatch, moto=False, vet=True)
    assert ni.pin_motorcycle_own_use_active() is False
    assert ni.pin_vet_pet_food_active() is True


def test_moto_own_use_scales_with_buyer_go(monkeypatch: pytest.MonkeyPatch) -> None:
    """2017 coefficient held: cell moves with motorcycle GO only."""
    bench = pd.DataFrame(0.0, index=[MOTO], columns=[MOTO])
    bench.loc[MOTO, MOTO] = 2_008.0e6
    go = pd.DataFrame(
        {2017: [7_580.0], 2019: [7_062.0]},
        index=pd.Index([MOTO], name='industry'),
    )
    monkeypatch.setattr(ni, 'benchmark_intermediate', lambda: bench)
    monkeypatch.setattr(diva, 'detail_gross_output_panel', lambda ec_adjusted=True: go)
    assert ni.motorcycle_own_use_cell(2019) == pytest.approx(
        2_008.0e6 * 7_062.0 / 7_580.0
    )


def test_vet_pet_food_scales_with_buyer_go_when_row_has_room(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bench = pd.DataFrame(0.0, index=[VET_ROW], columns=[VET_COL, 'other'])
    bench.loc[VET_ROW, VET_COL] = 5_838.0e6
    bench.loc[VET_ROW, 'other'] = 162.0e6
    go = pd.DataFrame(
        {2017: [42_612.0], 2023: [64_184.0]},
        index=pd.Index([VET_COL], name='industry'),
    )
    monkeypatch.setattr(ni, 'benchmark_intermediate', lambda: bench)
    monkeypatch.setattr(diva, 'detail_gross_output_panel', lambda ec_adjusted=True: go)
    go_scaled = 5_838.0e6 * 64_184.0 / 42_612.0
    # Large row target: GO path wins.
    assert ni.vet_pet_food_use_cell(2023, row_target_usd=20_000.0e6) == pytest.approx(
        go_scaled
    )


def test_vet_pet_food_caps_to_benchmark_share_of_row_target(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bench = pd.DataFrame(0.0, index=[VET_ROW], columns=[VET_COL, 'other'])
    bench.loc[VET_ROW, VET_COL] = 5_838.0e6
    bench.loc[VET_ROW, 'other'] = 162.0e6
    go = pd.DataFrame(
        {2017: [42_612.0], 2023: [64_184.0]},
        index=pd.Index([VET_COL], name='industry'),
    )
    monkeypatch.setattr(ni, 'benchmark_intermediate', lambda: bench)
    monkeypatch.setattr(diva, 'detail_gross_output_panel', lambda ec_adjusted=True: go)
    share = 5_838.0e6 / (5_838.0e6 + 162.0e6)
    row_target = 2_000.0e6
    assert ni.vet_pet_food_use_cell(2023, row_target_usd=row_target) == pytest.approx(
        share * row_target
    )


def test_zero_base_year_go_refuses_to_scale(monkeypatch: pytest.MonkeyPatch) -> None:
    bench = pd.DataFrame(0.0, index=[MOTO], columns=[MOTO])
    bench.loc[MOTO, MOTO] = 2_008.0e6
    go = pd.DataFrame(
        {2017: [0.0], 2019: [7_062.0]},
        index=pd.Index([MOTO], name='industry'),
    )
    monkeypatch.setattr(ni, 'benchmark_intermediate', lambda: bench)
    monkeypatch.setattr(diva, 'detail_gross_output_panel', lambda ec_adjusted=True: go)
    with pytest.raises(ValueError, match='non-positive base-year GO'):
        ni.motorcycle_own_use_cell(2019)


def test_pin_writes_only_the_named_cells(monkeypatch: pytest.MonkeyPatch) -> None:
    _flags(monkeypatch, moto=True, vet=True)
    monkeypatch.setattr(ni, 'motorcycle_own_use_cell', lambda year: 11.0)
    monkeypatch.setattr(ni, 'vet_pet_food_use_cell', lambda year: 13.0)
    block = pd.DataFrame(
        1.0,
        index=[MOTO, VET_ROW, 'other'],
        columns=[MOTO, VET_COL, '441000'],
    )
    out = ni.pin_motorcycle_own_use_cell(block, 2019)
    out = ni.pin_vet_pet_food_cell(out, 2019)
    assert out.at[MOTO, MOTO] == 11.0
    assert out.at[VET_ROW, VET_COL] == 13.0
    assert out.at[MOTO, VET_COL] == 1.0
    assert out.at[VET_ROW, MOTO] == 1.0
    assert out.at['other', '441000'] == 1.0


def test_derive_intermediate_use_writes_pins_on_the_default_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _flags(monkeypatch, moto=True, vet=True)
    shares = pd.DataFrame(
        0.25,
        index=pd.Index([MOTO, VET_ROW], name='commodity'),
        columns=pd.Index([MOTO, VET_COL], name='industry'),
    )
    control = pd.Series({MOTO: 100.0, VET_COL: 200.0}, name='industry')
    monkeypatch.setattr(ni, 'carried_column_shares', lambda *a, **k: shares)
    monkeypatch.setattr(ni, 'motorcycle_own_use_cell', lambda year: 11.0)
    monkeypatch.setattr(ni, 'vet_pet_food_use_cell', lambda year: 13.0)
    monkeypatch.setattr(ni, 'pin_electricity_cells', lambda block, year: block)
    monkeypatch.setattr(
        'bedrock.transform.iot.nowcast_s00300_use.overlay_s00300_intermediate_block',
        lambda block, year: block,
    )
    out = ni.derive_intermediate_use(2019, column_control=control)
    assert out.at[MOTO, MOTO] == 11.0
    assert out.at[VET_ROW, VET_COL] == 13.0
    # Explicit theta skips the pin writes.
    skipped = ni.derive_intermediate_use(2019, theta=0.5, column_control=control)
    assert skipped.at[MOTO, MOTO] == pytest.approx(25.0)
    assert skipped.at[VET_ROW, VET_COL] == pytest.approx(50.0)


def test_the_fit_holds_pinned_moto_and_vet_cells(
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
    seed.at[MOTO, MOTO] = 5e7
    seed.at[VET_ROW, VET_COL] = 6e7
    row_t = seed.sum(axis=1) * 1.2
    col_t = seed.sum(axis=0) * 1.2
    monkeypatch.setattr(fi, 'interior_row_targets', lambda year: row_t)
    monkeypatch.setattr(fi, 'interior_column_targets', lambda year: col_t)
    monkeypatch.setattr(ni, 'pin_motorcycle_own_use_active', lambda: True)
    monkeypatch.setattr(ni, 'pin_vet_pet_food_active', lambda: True)
    monkeypatch.setattr(ni, 'pinned_electricity_buyers', lambda year: [])
    monkeypatch.setattr(ni, 'pinned_gas_buyers', lambda: [])

    result = fi.fit_interior(2023, seed=seed)
    assert result.interior.at[MOTO, MOTO] == pytest.approx(
        seed.at[MOTO, MOTO], rel=1e-12
    )
    assert result.interior.at[VET_ROW, VET_COL] == pytest.approx(
        seed.at[VET_ROW, VET_COL], rel=1e-12
    )


def test_warn_negative_residual_after_pins_names_the_axis(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = pd.Series({VET_ROW: -8.0e9, '1111A0': 1.0e6})
    cols = pd.Series({VET_COL: 1.0e6, MOTO: 1.0e6})
    messages: list[str] = []

    def _warning(msg: str, *args: object) -> None:
        messages.append(msg % args if args else msg)

    monkeypatch.setattr(fi.logger, 'warning', _warning)
    fi.warn_negative_residual_after_pins(rows, cols, 2023)
    assert messages
    assert 'pinned Use cells exceed the residual interior target' in messages[0]
    assert VET_ROW in messages[0]


def test_fit_checks_residual_targets_after_subtracting_pins(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rng = np.random.default_rng(11)
    shape = (len(USA_2017_COMMODITY_CODES), len(USA_2017_INDUSTRY_CODES))
    seed = pd.DataFrame(
        np.where(rng.uniform(size=shape) < 0.4, rng.uniform(1, 9, size=shape), 0.0)
        * 1e7,
        index=pd.Index(USA_2017_COMMODITY_CODES, name='commodity'),
        columns=pd.Index(USA_2017_INDUSTRY_CODES, name='industry'),
    )
    seed.at[VET_ROW, VET_COL] = 9e9
    row_t = seed.sum(axis=1) * 1.05
    row_t.at[VET_ROW] = 1e9  # pin 9e9 > residual row target
    col_t = seed.sum(axis=0) * 1.05
    monkeypatch.setattr(fi, 'interior_row_targets', lambda year: row_t)
    monkeypatch.setattr(fi, 'interior_column_targets', lambda year: col_t)
    monkeypatch.setattr(ni, 'pin_motorcycle_own_use_active', lambda: False)
    monkeypatch.setattr(ni, 'pin_vet_pet_food_active', lambda: True)
    monkeypatch.setattr(ni, 'pinned_electricity_buyers', lambda year: [])
    monkeypatch.setattr(ni, 'pinned_gas_buyers', lambda: [])
    seen: list[float] = []

    def _capture(
        row_targets: pd.Series, column_targets: pd.Series, year: int
    ) -> None:
        del column_targets, year
        seen.append(float(row_targets.at[VET_ROW]))

    monkeypatch.setattr(fi, 'warn_negative_residual_after_pins', _capture)
    fi.fit_interior(2023, seed=seed)
    assert seen, 'fit_interior must check residual targets after subtracting pins'
    assert seen[0] < 0.0


def test_fixed_value_mask_holds_nonzero_moto_and_vet_pins(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _flags(monkeypatch, moto=True, vet=True)
    panel = pd.DataFrame(
        [[12.0, 0.0], [0.0, 3.0], [1.0, 1.0]],
        index=pd.Index([MOTO, VET_ROW, 'other'], name='commodity'),
        columns=pd.Index([MOTO, VET_COL], name='industry'),
    )
    fixed = mask.fixed_value_mask('use', 2024, panel, pce_constraint='none')
    assert bool(fixed.at[MOTO, MOTO]) is True
    assert bool(fixed.at[VET_ROW, VET_COL]) is True
    assert bool(fixed.at[MOTO, VET_COL]) is False
    assert bool(fixed.at[VET_ROW, MOTO]) is False
