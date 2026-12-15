"""What the US model release contains: each object, how it is built, and its metadata.

One release per year. The objects are the US model with imports at their foreign
emissions (``use_import_emission_factors`` on): ceda's US requirements, direct
emissions and final demand, bedrock's emissions per dollar built from them
(``transform/eeio/footprint.py``), bedrock's output and household emissions, and
ceda's import shares. Names are bedrock's own; the equations are numbered as in
EPA 600/R-23/319, Appendix C.

``Adom``, ``Aimp`` and ``B`` are ceda's US matrices: ceda rebalances trade and
adds international air and water CO2, so they differ from the ``Adom_USA``,
``Aimp_USA`` and ``B_USA`` snapshots. Everything that uses them is consistent
with ceda's import emission factors.
"""

# ruff: noqa: PLC0415
from __future__ import annotations

import typing as ta
from collections.abc import Callable

import pandas as pd

COMMODITY = 'commodity'
INDUSTRY = 'industry'
GAS = 'gas'
INDICATOR = 'indicator'

USD_PER_USD = 'USD/USD'
KG_PER_USD = 'kg CO2e/USD'
USD = 'USD'
KG = 'kg CO2e'

PRODUCER = 'producer'
PORT = 'US port value (customs value, freight, insurance, duty)'

BEDROCK = 'bedrock'
CEDA = 'ceda'
BOTH = 'bedrock, from ceda inputs'


class ReleaseObject(ta.NamedTuple):
    """One object in the release, and the fields that describe it."""

    name: str
    title: str
    #: What the rows are: commodity, industry, gas or indicator.
    rows: str
    #: What the columns are; empty for a vector.
    columns: str
    unit: str
    valuation: str
    formula: str
    source: str
    description: str
    getter: Callable[[], pd.DataFrame | pd.Series]


def _ceda_matrices() -> ta.Any:
    from bedrock.transform.eeio.derived import derive_ceda_us_matrices_usa

    return derive_ceda_us_matrices_usa()


def _factors() -> ta.Any:
    from bedrock.transform.eeio.derived import derive_M_m_usa

    return derive_M_m_usa()


def _final_demand() -> ta.Any:
    from bedrock.transform.eeio.derived import derive_ceda_us_final_demand_usa

    return derive_ceda_us_final_demand_usa()


def _C() -> pd.DataFrame:
    from bedrock.transform.eeio.derived import derive_C_usa

    return derive_C_usa()


def _Adom() -> pd.DataFrame:
    return ta.cast(pd.DataFrame, _ceda_matrices().A_dom)


def _Aimp() -> pd.DataFrame:
    return ta.cast(pd.DataFrame, _ceda_matrices().A_imp)


def _A() -> pd.DataFrame:
    return _Adom() + _Aimp()


def _L() -> pd.DataFrame:
    from bedrock.utils.math.formulas import compute_L_matrix

    return compute_L_matrix(A=_A())


def _Ldom() -> pd.DataFrame:
    from bedrock.utils.math.formulas import compute_L_matrix

    return compute_L_matrix(A=_Adom())


def _A_margin() -> pd.DataFrame:
    from bedrock.publish.model_objects import get_A_margin

    return get_A_margin()


def _B() -> pd.DataFrame:
    return ta.cast(pd.DataFrame, _ceda_matrices().B)


def _Mdom() -> pd.DataFrame:
    from bedrock.transform.eeio.footprint import compute_M_d

    return compute_M_d(B=_B(), A_d=_Adom())


def _M() -> pd.DataFrame:
    from bedrock.transform.eeio.derived import derive_M_with_imports_usa

    return derive_M_with_imports_usa()


def _Mimp() -> pd.DataFrame:
    return ta.cast(pd.DataFrame, _factors().M_m)


def _Mimp_fd() -> pd.DataFrame:
    M_m_fd = _factors().M_m_fd
    if M_m_fd is None:
        raise ValueError('the release needs ceda final-use import factors')
    return ta.cast(pd.DataFrame, M_m_fd)


def _characterize(M: pd.DataFrame) -> pd.DataFrame:
    """``C M``: kg CO2e of every gas summed into one indicator row."""
    out = _C() @ M
    out.columns.name = M.columns.name
    return out


def _q() -> pd.Series:
    from bedrock.publish.model_objects import get_q

    return get_q()


def _x() -> pd.Series:
    from bedrock.publish.model_objects import get_x

    return get_x()


def _exports() -> pd.Series:
    y = _final_demand()
    return ta.cast(pd.Series, y.y_nab - y.y_c_d)


def _household() -> pd.Series:
    from bedrock.transform.eeio.derived import derive_household_direct_emissions_usa

    return derive_household_direct_emissions_usa()


def _import_shares() -> pd.DataFrame:
    from bedrock.transform.eeio.derived import derive_ceda_import_shares_usa

    return derive_ceda_import_shares_usa()


def release_objects() -> list[ReleaseObject]:
    """Every object in the release, in workbook order."""
    C, CI = COMMODITY, COMMODITY
    return [
        # --- requirements ---
        ReleaseObject(
            'Adom',
            'Domestic direct requirements',
            C,
            CI,
            USD_PER_USD,
            PRODUCER,
            'Adom',
            CEDA,
            'Inputs from US producers per dollar of each commodity. ceda US_domestic_A.',
            _Adom,
        ),
        ReleaseObject(
            'Aimp',
            'Import direct requirements',
            C,
            CI,
            USD_PER_USD,
            PORT,
            'Aimp',
            CEDA,
            'Imported inputs per dollar of each commodity, at US port value. '
            'ceda US_import_A, after ceda rebalances trade.',
            _Aimp,
        ),
        ReleaseObject(
            'A',
            'Total direct requirements',
            C,
            CI,
            USD_PER_USD,
            PRODUCER,
            'A = Adom + Aimp',
            BOTH,
            'Domestic and imported inputs per dollar of each commodity.',
            _A,
        ),
        ReleaseObject(
            'Ldom',
            'Domestic total requirements',
            C,
            CI,
            USD_PER_USD,
            PRODUCER,
            'Ldom = (I - Adom)^-1',
            BOTH,
            'Output of US producers, direct and indirect, per dollar of final '
            'demand for each commodity.',
            _Ldom,
        ),
        ReleaseObject(
            'L',
            'Total requirements',
            C,
            CI,
            USD_PER_USD,
            PRODUCER,
            'L = (I - A)^-1',
            BOTH,
            'Total requirements treating imports as made like US goods. For '
            'comparison with earlier releases only; M does not use it.',
            _L,
        ),
        ReleaseObject(
            'A_margin',
            'Margin requirements',
            C,
            CI,
            USD_PER_USD,
            PRODUCER,
            'A_margin',
            BEDROCK,
            'Trade and transport margin, by margin commodity (rows), per dollar '
            'of each commodity bought at producer price (columns).',
            _A_margin,
        ),
        # --- emissions per dollar ---
        ReleaseObject(
            'B',
            'Direct emissions',
            GAS,
            C,
            KG_PER_USD,
            PRODUCER,
            'B',
            CEDA,
            'Emissions of US producers per dollar of output. ceda US_B: bedrock '
            'B_USA plus US carriers\' international air and water CO2.',
            _B,
        ),
        ReleaseObject(
            'Mdom',
            'Domestic total emissions',
            GAS,
            C,
            KG_PER_USD,
            PRODUCER,
            'Mdom = B Ldom (eq. 16)',
            BOTH,
            'Emissions in the US, direct and indirect, per dollar of each '
            'commodity made in the US.',
            _Mdom,
        ),
        ReleaseObject(
            'M',
            'Total emissions',
            GAS,
            C,
            KG_PER_USD,
            PRODUCER,
            'M = Mdom + Mimp Aimp Ldom (eq. 16-18)',
            BOTH,
            'Emissions in the US and abroad, direct and indirect, per dollar of '
            'each commodity made in the US. Checked against ceda\'s US M.',
            _M,
        ),
        ReleaseObject(
            'Mimp',
            'Import emission factors, industry use',
            GAS,
            C,
            KG_PER_USD,
            PORT,
            'Mimp',
            CEDA,
            'Emissions abroad per dollar of each commodity imported for use by US '
            'industries. ceda US_import_emission_factors, Use = intermediate.',
            _Mimp,
        ),
        ReleaseObject(
            'Mimp_fd',
            'Import emission factors, final use',
            GAS,
            C,
            KG_PER_USD,
            PORT,
            'Mimp_fd',
            CEDA,
            'Emissions abroad per dollar of each commodity imported for final '
            'users. ceda US_import_emission_factors, Use = final.',
            _Mimp_fd,
        ),
        # --- totals by indicator ---
        ReleaseObject(
            'D',
            'Direct emissions, total',
            INDICATOR,
            C,
            KG_PER_USD,
            PRODUCER,
            'D = C B',
            BOTH,
            'B summed over gases.',
            lambda: _characterize(_B()),
        ),
        ReleaseObject(
            'Ndom',
            'Domestic total emissions, total',
            INDICATOR,
            C,
            KG_PER_USD,
            PRODUCER,
            'Ndom = C Mdom',
            BOTH,
            'Mdom summed over gases.',
            lambda: _characterize(_Mdom()),
        ),
        ReleaseObject(
            'N',
            'Total emissions, total',
            INDICATOR,
            C,
            KG_PER_USD,
            PRODUCER,
            'N = C M (eq. 19)',
            BOTH,
            'M summed over gases.',
            lambda: _characterize(_M()),
        ),
        ReleaseObject(
            'Nimp',
            'Import emission factors, industry use, total',
            INDICATOR,
            C,
            KG_PER_USD,
            PORT,
            'Nimp = C Mimp',
            BOTH,
            'Mimp summed over gases.',
            lambda: _characterize(_Mimp()),
        ),
        ReleaseObject(
            'Nimp_fd',
            'Import emission factors, final use, total',
            INDICATOR,
            C,
            KG_PER_USD,
            PORT,
            'Nimp_fd = C Mimp_fd',
            BOTH,
            'Mimp_fd summed over gases.',
            lambda: _characterize(_Mimp_fd()),
        ),
        # --- output and final demand ---
        ReleaseObject(
            'q',
            'Commodity output',
            C,
            '',
            USD,
            PRODUCER,
            'q',
            BEDROCK,
            'Output of each commodity by US producers.',
            _q,
        ),
        ReleaseObject(
            'x',
            'Industry output',
            INDUSTRY,
            '',
            USD,
            PRODUCER,
            'x',
            BEDROCK,
            'Output of each US industry.',
            _x,
        ),
        ReleaseObject(
            'y_c_dom',
            'Final consumption from US producers',
            C,
            '',
            USD,
            PRODUCER,
            'y_c,d (eq. 2)',
            CEDA,
            'Households, investment and government buying from US producers. No '
            'exports. ceda US_y_c, domestic.',
            lambda: _final_demand().y_c_d,
        ),
        ReleaseObject(
            'y_c_imp',
            'Final consumption from imports',
            C,
            '',
            USD,
            PORT,
            'y_c,m (eq. 3)',
            CEDA,
            'Households, investment and government buying imports. ceda US_y_c, '
            'imported.',
            lambda: _final_demand().y_c_m,
        ),
        ReleaseObject(
            'y_nab',
            'Final demand on US producers',
            C,
            '',
            USD,
            PRODUCER,
            'y_nab = y_c,d + exports',
            CEDA,
            'Final consumption from US producers plus exports. ceda US_y_nab.',
            lambda: _final_demand().y_nab,
        ),
        ReleaseObject(
            'exports',
            'Exports',
            C,
            '',
            USD,
            PRODUCER,
            'y_nab - y_c,d',
            CEDA,
            'Exports of each commodity, as ceda balances them.',
            _exports,
        ),
        # --- households ---
        ReleaseObject(
            'h',
            'Household direct emissions',
            GAS,
            '',
            KG,
            '',
            'h_h = e_h (eq. 6)',
            BEDROCK,
            'Emissions of US households themselves: vehicles, home fuel use, '
            'septic systems, refrigerants. F01000 in the GHG FBS.',
            _household,
        ),
        # --- import shares ---
        ReleaseObject(
            'import_shares',
            'Import shares by country',
            'commodity x country x use',
            '',
            'USD; share',
            PORT,
            'ImportValue; CountryShare',
            CEDA,
            'Where US imports of each commodity come from, for industry use, final '
            'use and in total: value and share of the commodity\'s imports for that '
            'use. ceda US_import_shares.',
            _import_shares,
        ),
    ]
