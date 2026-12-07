"""Import duty by commodity for ``import_duty_USA`` (#1356)."""

from __future__ import annotations

import pandas as pd
import pytest

from bedrock.transform.eeio.import_duty import (
    allocate_import_charges,
    allocate_import_duty,
    charge_share_by_sector,
    check_charges_against_census,
    duty_share_by_sector,
)

#: Three BEA commodities into four Cornerstone sectors: ``b`` splits 50/50 into
#: ``B1`` and ``B2``; ``c`` has no imports; ``4200ID`` takes nothing.
CORRESP = pd.DataFrame(
    {
        'a': [1.0, 0.0, 0.0, 0.0, 0.0],
        'b': [0.0, 0.5, 0.5, 0.0, 0.0],
        'c': [0.0, 0.0, 0.0, 1.0, 0.0],
    },
    index=['A', 'B1', 'B2', 'C', '4200ID'],
)
MCIF = pd.Series({'a': 90.0, 'b': 380.0, 'c': 0.0})
MDTY = pd.Series({'a': 10.0, 'b': 20.0, 'c': 0.0})


def test_share_is_duty_over_port_value_and_passes_to_split_sectors() -> None:
    share = duty_share_by_sector(MCIF, MDTY, CORRESP)
    assert share['A'] == pytest.approx(0.10)
    assert share['B1'] == pytest.approx(0.05)
    assert share['B2'] == pytest.approx(0.05)
    assert share['C'] == 0.0
    assert share['4200ID'] == 0.0


def test_duty_sums_to_total_and_stays_within_imports() -> None:
    share = duty_share_by_sector(MCIF, MDTY, CORRESP)
    # The snapshot's own import rows, after its own rescaling.
    imports = pd.Series({'A': 200.0, 'B1': 100.0, 'B2': 300.0, 'C': 0.0, '4200ID': 0.0})
    raw_total = 0.10 * 200.0 + 0.05 * 400.0
    total = raw_total * 1.005
    duty = allocate_import_duty(share, imports, total)

    assert float(duty.sum()) == pytest.approx(total)
    assert (duty >= 0.0).all()
    assert (duty <= imports).all()
    assert duty[imports == 0.0].eq(0.0).all()
    # It follows the snapshot's import rows, not the Supply table's values.
    assert duty['B2'] == pytest.approx(3.0 * duty['B1'])


def test_large_rescale_is_refused() -> None:
    share = duty_share_by_sector(MCIF, MDTY, CORRESP)
    imports = pd.Series({'A': 200.0, 'B1': 100.0, 'B2': 300.0, 'C': 0.0, '4200ID': 0.0})
    with pytest.raises(ValueError, match='rescale'):
        allocate_import_duty(share, imports, 80.0)


def test_duty_with_nowhere_to_go_is_refused() -> None:
    share = duty_share_by_sector(MCIF, MDTY, CORRESP)
    imports = pd.Series(0.0, index=CORRESP.index)
    with pytest.raises(ValueError, match='no duty'):
        allocate_import_duty(share, imports, 5.0)


def test_charges_sit_inside_mcif_and_skip_services() -> None:
    # 'c' is a service: it has imports but no Census charge rate.
    mcif = pd.Series({'a': 90.0, 'b': 380.0, 'c': 50.0})
    mdty = pd.Series({'a': 10.0, 'b': 20.0, 'c': 0.0})
    rate = pd.Series({'a': 0.04, 'b': 0.02})
    share = charge_share_by_sector(mcif, mdty, rate, CORRESP)
    assert share['A'] == pytest.approx(0.04 * 90.0 / 100.0)
    assert share['B1'] == pytest.approx(0.02 * 380.0 / 400.0)
    assert share['C'] == 0.0

    imports = pd.Series(
        {'A': 200.0, 'B1': 100.0, 'B2': 300.0, 'C': 50.0, '4200ID': 0.0}
    )
    duty = allocate_import_duty(
        duty_share_by_sector(mcif, mdty, CORRESP), imports, 40.0
    )
    charges = allocate_import_charges(share, imports, duty)
    assert (charges >= 0.0).all()
    assert (charges <= imports - duty).all()
    assert charges['C'] == 0.0
    assert charges[imports == 0.0].eq(0.0).all()
    # It follows the snapshot's import rows.
    assert charges['B2'] == pytest.approx(3.0 * charges['B1'])


def test_charges_above_imports_less_duty_are_refused() -> None:
    imports = pd.Series({'A': 100.0})
    with pytest.raises(ValueError, match='reach imports'):
        allocate_import_charges(pd.Series({'A': 0.5}), imports, pd.Series({'A': 60.0}))


def test_negative_mcif_is_refused_not_clipped() -> None:
    with pytest.raises(ValueError, match='negative MCIF'):
        duty_share_by_sector(pd.Series({'a': -5.0, 'b': 380.0}), MDTY, CORRESP)


def test_duty_equal_to_imports_is_refused() -> None:
    # Ceda rejects duty >= imports, so bedrock does too.
    imports = pd.Series({'A': 10.0})
    with pytest.raises(ValueError, match='reaches imports'):
        allocate_import_duty(pd.Series({'A': 0.5}), imports, 10.0, max_rescale=2.0)


def test_charges_total_is_checked_against_census() -> None:
    check_charges_against_census(92.0, 100.0)
    with pytest.raises(ValueError, match='outside'):
        check_charges_against_census(60.0, 100.0)
    with pytest.raises(ValueError, match='outside'):
        check_charges_against_census(120.0, 100.0)
