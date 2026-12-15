"""US consumption-based emissions with import emission factors (#1365, #1367).

The equations follow EPA 600/R-23/319, *Consumption-Based Greenhouse Gas
Inventories for Northeastern States* (2024), Appendix C, numbered as there.
Bedrock's ``B`` is already in kg CO2e by gas, so the characterization ``c``
(``C``) is a sum over gases and every result here keeps its gas rows.

Symbols:

- ``B``: direct emissions per dollar of domestic output, gas x commodity.
- ``A_d``, ``A_m``: domestic and import direct requirements.
- ``L_d = (I - A_d)^-1``: domestic total requirements.
- ``M_m``: emissions per dollar of imports used by industries; ``M_m_fd``: per
  dollar of imports bought by final users.
- ``y_d``, ``y_m``: final consumption (households, investment, government; no
  exports) bought from US producers and from imports.
- ``e_h``: direct emissions of households, by gas.
"""

from __future__ import annotations

import typing as ta

import pandas as pd

from bedrock.utils.math.formulas import compute_L_matrix, compute_M_matrix


class FootprintParts(ta.NamedTuple):
    """The three parts of the footprint, gas x commodity consumed, kg CO2e."""

    #: Equation 7 without ``h_h``: US emissions to make what US consumers buy
    #: from US producers, ``M_d ŷ_d``.
    domestic: pd.DataFrame
    #: Equation 8: emissions abroad of the imports used to make it,
    #: ``M_m A_m L_d ŷ_d``.
    imports_in_us_goods: pd.DataFrame
    #: Equation 9: emissions abroad of the imports US consumers buy, ``M_m ŷ_m``.
    imports_to_final_users: pd.DataFrame


def compute_M_d(*, B: pd.DataFrame, A_d: pd.DataFrame) -> pd.DataFrame:
    """Equation 16: ``M_d = B L_d``, domestic emissions per dollar."""
    return compute_M_matrix(B=B, L=compute_L_matrix(A=A_d))


def compute_M_mi(
    *, M_m: pd.DataFrame, A_m: pd.DataFrame, A_d: pd.DataFrame
) -> pd.DataFrame:
    """Equation 17: ``M_mi = M_m A_m L_d``, import emissions per dollar."""
    return compute_M_matrix(B=M_m @ A_m, L=compute_L_matrix(A=A_d))


def compute_M_with_imports(
    *, B: pd.DataFrame, M_m: pd.DataFrame, A_m: pd.DataFrame, A_d: pd.DataFrame
) -> pd.DataFrame:
    """Equation 18: ``M = M_d + M_mi = (B + M_m A_m) L_d``.

    One inverse for both parts; equal to ``compute_M_d + compute_M_mi``.
    Equation 19, ``N = C M``, is ``compute_n(M=...)``.
    """
    return compute_M_matrix(B=B + M_m @ A_m, L=compute_L_matrix(A=A_d))


def compute_footprint_parts(
    *,
    M_d: pd.DataFrame,
    M_mi: pd.DataFrame,
    M_m_fd: pd.DataFrame,
    y_d: pd.Series[float],
    y_m: pd.Series[float],
) -> FootprintParts:
    """Equations 7-9, by gas and commodity consumed, without ``h_h``."""
    return FootprintParts(
        domestic=M_d * y_d,
        imports_in_us_goods=M_mi * y_d,
        imports_to_final_users=M_m_fd * y_m,
    )


def compute_household_direct(*, e_h: pd.Series[float]) -> pd.Series[float]:
    """Equations 4-6: ``h_h = e_h``, by gas.

    With all of households' final consumption in ``y``, the household factor
    ``b_h = e_h / (y_h i)`` times household demand gives back ``e_h``.
    """
    return e_h.copy()


def compute_consumption_footprint(
    parts: FootprintParts, h_h: pd.Series[float] | None = None
) -> pd.Series[float]:
    """Equation 10: the footprint by gas, the sum of every part.

    Without ``h_h`` this is ceda's ``usa_consumption_footprint``.
    """
    total = sum(part.sum(axis=1) for part in parts)
    footprint = ta.cast('pd.Series[float]', total)
    if h_h is not None:
        footprint = footprint + h_h.reindex(footprint.index, fill_value=0.0)
    return footprint
