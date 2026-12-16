"""Consumption-based emissions, EPA 600/R-23/319 Appendix C, on a 2-sector model."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from bedrock.transform.eeio.footprint import (
    FootprintParts,
    check_M_parts,
    compute_consumption_footprint,
    compute_footprint_parts,
    compute_household_direct,
    compute_M_d,
    compute_M_mi,
    compute_M_with_imports,
)
from bedrock.utils.math.formulas import compute_n

SECTORS = pd.Index(['a', 'b'], name='sector')
GASES = pd.Index(['CH4', 'CO2'], name='Flowable')
B = pd.DataFrame([[0.1, 0.0], [1.0, 2.0]], index=GASES, columns=SECTORS)
A_D = pd.DataFrame([[0.2, 0.1], [0.3, 0.0]], index=SECTORS, columns=SECTORS)
A_M = pd.DataFrame([[0.05, 0.0], [0.1, 0.2]], index=SECTORS, columns=SECTORS)
M_M = pd.DataFrame([[0.2, 0.1], [3.0, 1.5]], index=GASES, columns=SECTORS)
M_M_FD = pd.DataFrame([[0.3, 0.0], [4.0, 1.0]], index=GASES, columns=SECTORS)
Y_D = pd.Series([100.0, 50.0], index=SECTORS)
Y_M = pd.Series([10.0, 20.0], index=SECTORS)
L_D = np.linalg.inv(np.eye(2) - A_D.to_numpy())


def _parts() -> FootprintParts:
    return compute_footprint_parts(
        M_d=compute_M_d(B=B, A_d=A_D),
        M_mi=compute_M_mi(M_m=M_M, A_m=A_M, A_d=A_D),
        M_m_fd=M_M_FD,
        y_d=Y_D,
        y_m=Y_M,
    )


def test_m_d_is_b_l_d() -> None:
    """Equation 16."""
    np.testing.assert_allclose(compute_M_d(B=B, A_d=A_D).to_numpy(), B.to_numpy() @ L_D)


def test_m_mi_is_m_m_a_m_l_d() -> None:
    """Equation 17."""
    expected = M_M.to_numpy() @ A_M.to_numpy() @ L_D
    np.testing.assert_allclose(
        compute_M_mi(M_m=M_M, A_m=A_M, A_d=A_D).to_numpy(), expected
    )


def test_m_is_m_d_plus_m_mi() -> None:
    """Equation 18, and N = C M (equation 19) as column sums."""
    M = compute_M_with_imports(B=B, M_m=M_M, A_m=A_M, A_d=A_D)
    parts = compute_M_d(B=B, A_d=A_D) + compute_M_mi(M_m=M_M, A_m=A_M, A_d=A_D)
    np.testing.assert_allclose(M.to_numpy(), parts.to_numpy())
    np.testing.assert_allclose(compute_n(M=M).to_numpy(), M.to_numpy().sum(axis=0))


def test_parts_are_by_gas_and_commodity_consumed() -> None:
    """Equations 7-9: each part is M times diag(y)."""
    parts = _parts()
    M_d = B.to_numpy() @ L_D
    M_mi = M_M.to_numpy() @ A_M.to_numpy() @ L_D
    np.testing.assert_allclose(parts.domestic.to_numpy(), M_d @ np.diag(Y_D))
    np.testing.assert_allclose(
        parts.imports_in_us_goods.to_numpy(), M_mi @ np.diag(Y_D)
    )
    np.testing.assert_allclose(
        parts.imports_to_final_users.to_numpy(), M_M_FD.to_numpy() @ np.diag(Y_M)
    )
    for part in parts:
        assert list(part.index) == list(GASES)
        assert list(part.columns) == list(SECTORS)


def test_footprint_is_the_sum_of_the_parts() -> None:
    """Equation 10, which equals M y_d + M_m_fd y_m."""
    footprint = compute_consumption_footprint(_parts())
    M = compute_M_with_imports(B=B, M_m=M_M, A_m=A_M, A_d=A_D)
    expected = M.to_numpy() @ Y_D.to_numpy() + M_M_FD.to_numpy() @ Y_M.to_numpy()
    np.testing.assert_allclose(footprint.to_numpy(), expected)


def test_household_direct_emissions_are_added_by_gas() -> None:
    """Equation 6: h_h = e_h, added to the total (equation 7)."""
    e_h = pd.Series({'CO2': 500.0})
    h_h = compute_household_direct(e_h=e_h)
    without = compute_consumption_footprint(_parts())
    with_h = compute_consumption_footprint(_parts(), h_h)
    assert with_h['CO2'] - without['CO2'] == pytest.approx(500.0)
    assert with_h['CH4'] == pytest.approx(without['CH4'])


def _check(M: pd.DataFrame) -> float:
    return check_M_parts(M=M, M_d=compute_M_d(B=B, A_d=A_D), M_m=M_M, A_m=A_M, A_d=A_D)


M_FULL = compute_M_with_imports(B=B, M_m=M_M, A_m=A_M, A_d=A_D)


def test_m_parts_check_passes_on_the_model() -> None:
    assert _check(M_FULL) < 1e-12


def test_m_below_m_d_fails() -> None:
    M = M_FULL.copy()
    M.iloc[1, 0] = compute_M_d(B=B, A_d=A_D).to_numpy()[1, 0] - 0.5
    with pytest.raises(ValueError, match='below M_d'):
        _check(M)


def test_parts_that_do_not_add_up_fail() -> None:
    with pytest.raises(ValueError, match='differs from M_m A_m L_d'):
        _check(M_FULL * 1.01)
