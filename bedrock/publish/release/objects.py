"""What the US model release contains: each object, how it is built, and its metadata.

One release per year. The objects are the US model with imports at their foreign
emissions, from one ceda build (:class:`CedaBuild`): ceda's US requirements, direct
emissions and final demand, bedrock's emissions per dollar built from them
(``transform/eeio/footprint.py``), bedrock's output and household emissions, and
ceda's import shares. Names are bedrock's own. Every matrix and vector is
indexed by commodity; nothing is by industry.

``Adom``, ``Aimp`` and ``B`` are ceda's US matrices: ceda rebalances trade and
adds international air and water CO2, so they differ from the ``Adom_USA``,
``Aimp_USA`` and ``B_USA`` snapshots. Everything that uses them is consistent
with ceda's import emission factors.
"""

# ruff: noqa: PLC0415
from __future__ import annotations

import logging
import typing as ta
from collections.abc import Callable

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

COMMODITY = 'commodity'
GAS = 'gas'
INDICATOR = 'indicator'
#: The one indicator row: every gas summed.
TOTAL_GHGS = 'Total GHGs'

USD_PER_USD = 'USD/USD'
KG_PER_USD = 'kg CO2e/USD'
USD = 'USD'
KG = 'kg CO2e'

PRODUCER = 'producer'
#: Customs value plus freight, insurance and duty; defined in the Dictionary.
PORT = 'US port value'

#: Negative coefficients down to this size are rounding; they are set to 0.
NEGATIVE_COEFFICIENT_FLOOR = 1e-6
#: Negative final demand down to this many dollars is rounding; set to 0.
NEGATIVE_DOLLAR_FLOOR = 1.0
#: How far each cell of M may move from ceda's M once those are set to 0.
M_AGAINST_CEDA_RTOL = 1e-5
#: Air and water transport: ceda adds US operators' international CO2 to them.
INTERNATIONAL_TRANSPORT: tuple[str, ...] = ('481000', '483000')

BEDROCK = 'bedrock'
CEDA = 'ceda'
BOTH = 'bedrock, from ceda inputs'


class CedaBuild(ta.NamedTuple):
    """The ceda build a release reads: model year and git sha in the file names."""

    year: int
    version: str


class ReleaseObject(ta.NamedTuple):
    """One object in the release, and the fields that describe it."""

    name: str
    title: str
    #: What the rows are: commodity, gas or indicator.
    rows: str
    #: What the columns are; empty for a vector.
    columns: str
    unit: str
    valuation: str
    formula: str
    source: str
    description: str
    getter: Callable[[CedaBuild], pd.DataFrame | pd.Series]


def _ceda_matrices(b: CedaBuild) -> ta.Any:
    from bedrock.transform.eeio.derived import derive_ceda_us_matrices_usa

    return derive_ceda_us_matrices_usa(b.year, b.version)


def _factors(b: CedaBuild) -> ta.Any:
    from bedrock.transform.eeio.derived import derive_M_m_usa

    return derive_M_m_usa(b.year, b.version)


def _final_demand(b: CedaBuild) -> ta.Any:
    from bedrock.transform.eeio.derived import derive_ceda_us_final_demand_usa

    return derive_ceda_us_final_demand_usa(b.year, b.version)


Value = ta.TypeVar('Value', pd.DataFrame, pd.Series)


def zero_small_negatives(value: Value, floor: float, name: str) -> Value:
    """Set negatives down to ``-floor`` to 0; raise on any below ``-floor``.

    Negatives this small are taken as rounding; larger ones are errors.
    """
    values = value.to_numpy(dtype=float)
    if (values < -floor).any():
        raise ValueError(
            f'{name} has negatives below -{floor:g}: min {np.nanmin(values):.3g}'
        )
    count = int((values < 0).sum())
    if count:
        logger.info(
            'release: %s has %d negatives down to %.3g, set to 0',
            name,
            count,
            np.nanmin(values),
        )
    return value.mask(value < 0, 0.0)


def _Adom(b: CedaBuild) -> pd.DataFrame:
    return zero_small_negatives(
        ta.cast(pd.DataFrame, _ceda_matrices(b).A_dom),
        NEGATIVE_COEFFICIENT_FLOOR,
        'Adom',
    )


def _Aimp(b: CedaBuild) -> pd.DataFrame:
    return zero_small_negatives(
        ta.cast(pd.DataFrame, _ceda_matrices(b).A_imp),
        NEGATIVE_COEFFICIENT_FLOOR,
        'Aimp',
    )


def _A(b: CedaBuild) -> pd.DataFrame:
    return _Adom(b) + _Aimp(b)


def _L(b: CedaBuild) -> pd.DataFrame:
    from bedrock.utils.math.formulas import compute_L_matrix

    return compute_L_matrix(A=_A(b))


def _Ldom(b: CedaBuild) -> pd.DataFrame:
    from bedrock.utils.math.formulas import compute_L_matrix

    return compute_L_matrix(A=_Adom(b))


def _A_margin(b: CedaBuild) -> pd.DataFrame:
    from bedrock.transform.eeio.derived import derive_ceda_A_margin_usa

    return derive_ceda_A_margin_usa(b.year, b.version)


def _B(b: CedaBuild) -> pd.DataFrame:
    return ta.cast(pd.DataFrame, _ceda_matrices(b).B)


def _Mdom(b: CedaBuild) -> pd.DataFrame:
    from bedrock.transform.eeio.footprint import compute_M_d

    return compute_M_d(B=_B(b), A_d=_Adom(b))


def _M(b: CedaBuild) -> pd.DataFrame:
    """``Mdom + Mimp Aimp Ldom`` on the release's own matrices.

    Checked cell by cell against ceda's M (``derive_M_with_imports_usa``, itself
    checked to 1e-10), to ``M_AGAINST_CEDA_RTOL``: they differ only where small
    negatives were set to 0.
    """
    from bedrock.transform.eeio.derived import derive_M_with_imports_usa
    from bedrock.transform.eeio.footprint import compute_M_with_imports

    M = compute_M_with_imports(B=_B(b), M_m=_Mimp(b), A_m=_Aimp(b), A_d=_Adom(b))
    check_close_to_ceda(M, derive_M_with_imports_usa(b.year, b.version), 'M')
    return M


def check_close_to_ceda(
    value: pd.DataFrame,
    ceda: pd.DataFrame,
    name: str,
    rtol: float = M_AGAINST_CEDA_RTOL,
) -> None:
    """Raise unless each cell is within ``rtol`` of ceda's (1e-10 of its largest)."""
    ceda = ceda.reindex(index=value.index, columns=value.columns)
    if ceda.isna().to_numpy().any():
        raise ValueError(f"{name} and ceda's do not cover the same rows and columns")
    diff = np.abs(value.to_numpy() - ceda.to_numpy())
    tol = rtol * np.abs(ceda.to_numpy()) + 1e-10 * np.abs(ceda.to_numpy()).max()
    if (diff > tol).any():
        raise ValueError(
            f"{name} differs from ceda's by more than {rtol:g} in "
            f'{int((diff > tol).sum())} cells'
        )


def _ceda_import_factors(b: CedaBuild) -> tuple[pd.DataFrame, pd.DataFrame]:
    """ceda's ``M_m`` (industry use) and ``M_m_fd`` (final use)."""
    factors = _factors(b)
    if factors.M_m_fd is None:
        raise ValueError('the release needs ceda final-use import factors')
    return ta.cast(pd.DataFrame, factors.M_m), ta.cast(pd.DataFrame, factors.M_m_fd)


def _imported_for(b: CedaBuild) -> tuple[pd.Series, pd.Series]:
    """Which commodities US industries import (a non-zero row of ``Aimp``) and
    which US final users import (non-zero ``yimp``)."""
    Aimp = _Aimp(b)
    industry = (Aimp.abs().sum(axis=1) > 0).astype(bool)
    final = (_final_demand(b).y_c_m.reindex(Aimp.index).fillna(0.0).abs() > 0).astype(
        bool
    )
    return ta.cast(pd.Series, industry), ta.cast(pd.Series, final)


def with_other_use(
    factors: pd.DataFrame,
    other: pd.DataFrame,
    imported: pd.Series,
    other_imported: pd.Series,
) -> pd.DataFrame:
    """``factors``, with the ``other`` use's factor for each commodity imported
    only for the other use.

    ceda weights a commodity with no imports for a use by an average country
    mix. Its imports for the other use are the real mix, and the two factors
    differ only in their weights, so this gives that commodity the other
    factor. Results do not move: the replaced factor multiplies zero imports.
    """
    take = (
        (~imported & other_imported).reindex(factors.columns).fillna(False).astype(bool)
    )
    out = factors.copy()
    out.loc[:, take.to_numpy()] = other.reindex(
        index=factors.index, columns=factors.columns
    ).loc[:, take.to_numpy()]
    return out


def _Mimp(b: CedaBuild) -> pd.DataFrame:
    M_m, M_m_fd = _ceda_import_factors(b)
    industry, final = _imported_for(b)
    return with_other_use(M_m, M_m_fd, industry, final)


def _Mimp_fd(b: CedaBuild) -> pd.DataFrame:
    M_m, M_m_fd = _ceda_import_factors(b)
    industry, final = _imported_for(b)
    return with_other_use(M_m_fd, M_m, final, industry)


def _sum_gases(M: pd.DataFrame) -> pd.DataFrame:
    """kg CO2e of every gas summed into one row: the rows are already CO2e."""
    out = M.sum(axis=0).to_frame(TOTAL_GHGS).T
    out.index.name = INDICATOR
    out.columns.name = M.columns.name
    return out


def _B_without_international(b: CedaBuild) -> pd.DataFrame:
    """ceda's ``B`` less US operators' international air and water CO2.

    That is bedrock's ``B_USA``, which ceda built on. Raises unless the two
    differ only in those cells, by a non-negative amount.
    """
    from bedrock.transform.eeio.derived import derive_ceda_B_usa

    B = _B(b)
    B_usa = derive_ceda_B_usa(b.year, b.version).reindex(
        index=B.index, columns=B.columns
    )
    if B_usa.isna().to_numpy().any():
        raise ValueError("B_USA does not cover ceda's B")
    added = B - B_usa
    outside = added.drop(
        index='CO2', columns=list(INTERNATIONAL_TRANSPORT), errors='ignore'
    )
    if (outside.abs().to_numpy() > 1e-12).any() or (added.to_numpy() < -1e-12).any():
        raise ValueError(
            "ceda's B differs from B_USA outside the international CO2 of "
            f'{", ".join(INTERNATIONAL_TRANSPORT)}'
        )
    return B_usa


def _n_margin(b: CedaBuild) -> pd.DataFrame:
    """``n_dm A_margin``: emissions of the margins on each commodity bought.

    ``n_dm`` is ``n`` without US operators' international air and water CO2:
    the margins are domestic, as in the published margin emission factors.
    """
    M_dm = compute_M_with_imports_from(_B_without_international(b), b)
    n = _sum_gases(M_dm)
    A_margin = _A_margin(b).reindex(index=n.columns, columns=n.columns)
    if A_margin.isna().to_numpy().any():
        raise ValueError('A_margin does not cover the commodities of n')
    out = n @ A_margin
    out.columns.name = n.columns.name
    return out


def compute_M_with_imports_from(B: pd.DataFrame, b: CedaBuild) -> pd.DataFrame:
    """``(B + Mimp Aimp) Ldom`` with the release's import and domestic matrices."""
    from bedrock.transform.eeio.footprint import compute_M_with_imports

    return compute_M_with_imports(B=B, M_m=_Mimp(b), A_m=_Aimp(b), A_d=_Adom(b))


def _phi(b: CedaBuild) -> pd.Series:
    """Producer over purchaser value, ``1 / (1 + sum_i A_margin[i, j])``."""
    phi = 1.0 / (1.0 + _A_margin(b).sum(axis=0))
    phi.name = 'phi'
    return phi


def _ynab(b: CedaBuild) -> pd.Series:
    return zero_small_negatives(
        ta.cast(pd.Series, _final_demand(b).y_nab), NEGATIVE_DOLLAR_FLOOR, 'ynab'
    )


def _q(b: CedaBuild) -> pd.Series:
    """``Ldom ynab``: ceda's y_nab is ``q - Adom q``, so this gives back q."""
    Ldom = _Ldom(b)
    q = Ldom @ _ynab(b).reindex(Ldom.columns).fillna(0.0)
    q.name = 'q'
    return q


def _E(b: CedaBuild) -> pd.DataFrame:
    """``B diag(q)``: emissions by gas and commodity, from ceda's B."""
    B = _B(b)
    return B * _q(b).reindex(B.columns).to_numpy()


def _exports(b: CedaBuild) -> pd.Series:
    exports = _ynab(b) - _final_demand(b).y_c_d
    return zero_small_negatives(
        ta.cast(pd.Series, exports), NEGATIVE_DOLLAR_FLOOR, 'exports'
    )


def _household(_b: CedaBuild) -> pd.Series:
    from bedrock.transform.eeio.derived import derive_household_direct_emissions_usa

    return derive_household_direct_emissions_usa()


IMPORT_SHARE_COLUMNS: tuple[str, ...] = ('Sector', 'Country', 'CountryShare')


def _import_shares(b: CedaBuild) -> pd.DataFrame:
    """Each country's share of US imports of each commodity, all uses together.

    ceda's ``total`` rows (industry and final use), with country names.
    """
    from bedrock.publish.release.countries import country_name
    from bedrock.transform.eeio.derived import derive_ceda_import_shares_usa

    shares = derive_ceda_import_shares_usa(b.year, b.version)
    shares = shares.loc[shares['Use'] == 'total', list(IMPORT_SHARE_COLUMNS)]
    return shares.assign(Country=shares['Country'].map(country_name)).reset_index(
        drop=True
    )


def release_objects() -> list[ReleaseObject]:
    """Every object in the release, in alphabetical order (the workbook's)."""
    C, CI = COMMODITY, COMMODITY
    objects = [
        # --- requirements ---
        ReleaseObject(
            'Adom',
            'Domestic direct requirements',
            C,
            CI,
            USD_PER_USD,
            PRODUCER,
            'Adom = A_mrio[US, US]',
            CEDA,
            'Inputs from US producers per dollar of each commodity: the US-to-US '
            'block of the multi-regional A, A_mrio.',
            _Adom,
        ),
        ReleaseObject(
            'Aimp',
            'Import direct requirements',
            C,
            CI,
            USD_PER_USD,
            PORT,
            'Aimp[i, j] = sum over countries c of A_mrio[(c, i), (US, j)] '
            '/ (1 - duty_i - charges_i)',
            CEDA,
            'Imported inputs per dollar of each commodity: imports from every '
            'country into US industries in the multi-regional A, A_mrio, after '
            'trade is rebalanced, scaled up from the exporter\'s price to US port value by the '
            'shares of duty and of freight and insurance in imports of each '
            'commodity.',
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
            'A_margin[i, j] = margin paid to margin commodity i on purchases of j '
            '/ producer value of j',
            BEDROCK,
            'Trade and transport margin, by margin commodity (rows), per dollar '
            'of each commodity bought at producer price (columns), from each '
            'commodity\'s own margins in the Margins table. Electricity delivery '
            'is a margin on electricity.',
            _A_margin,
        ),
        # --- emissions ---
        ReleaseObject(
            'E',
            'Direct emissions by gas and commodity',
            GAS,
            C,
            KG,
            '',
            'E = B diag(q)',
            BOTH,
            'Emissions of US producers, by the commodity they make. Includes US '
            'carriers\' international air and water CO2.',
            _E,
        ),
        ReleaseObject(
            'B',
            'Direct emissions by gas',
            GAS,
            C,
            KG_PER_USD,
            PRODUCER,
            'B = E_ind x^-1 V q^-1',
            CEDA,
            'Emissions of US producers per dollar of output. E_ind is emissions '
            'by gas and industry in kg CO2e (kg of each flowable times its GWP, '
            'in the gwps sheet), x industry output, V the Make table and q '
            'commodity output. Includes US carriers\' international air and '
            'water CO2.',
            _B,
        ),
        ReleaseObject(
            'Mdom',
            'Domestic direct + indirect emissions by gas',
            GAS,
            C,
            KG_PER_USD,
            PRODUCER,
            'Mdom = B Ldom',
            BOTH,
            'Emissions in the US, direct and indirect, per dollar of each '
            'commodity made in the US.',
            _Mdom,
        ),
        ReleaseObject(
            'M',
            'Direct + indirect emissions by gas',
            GAS,
            C,
            KG_PER_USD,
            PRODUCER,
            'M = Mdom + Mimp Aimp Ldom',
            BOTH,
            'Emissions in the US and abroad, direct and indirect, per dollar of '
            'each commodity made in the US.',
            _M,
        ),
        ReleaseObject(
            'Mimp',
            'Import emission factors by gas, industry use',
            GAS,
            C,
            KG_PER_USD,
            PORT,
            'Mimp[:, j] = sum over countries c of w_cj M_mrio[:, (c, j)] '
            '(1 - duty_j - charges_j)',
            CEDA,
            'Emissions abroad per dollar of each commodity imported for use by US '
            'industries. w_cj is country c\'s share of US industries\' imports of '
            'j and M_mrio[:, (c, j)] is total emissions per dollar of j made in c. '
            'The last term moves the factor from the exporter\'s price to US port '
            'value. A commodity imported only by final users takes Mimp_fd.',
            _Mimp,
        ),
        ReleaseObject(
            'Mimp_fd',
            'Import emission factors by gas, final use',
            GAS,
            C,
            KG_PER_USD,
            PORT,
            'Mimp_fd[:, j] = sum over countries c of w_fd,cj M_mrio[:, (c, j)] '
            '(1 - duty_j - charges_j)',
            CEDA,
            'Emissions abroad per dollar of each commodity imported for final '
            'users. As Mimp, with w_fd,cj country c\'s share of US final users\' '
            'imports of j. A commodity imported only by industries takes Mimp.',
            _Mimp_fd,
        ),
        # --- totals by indicator ---
        ReleaseObject(
            'd',
            'Direct emissions, total GHGs',
            INDICATOR,
            C,
            KG_PER_USD,
            PRODUCER,
            'd = sum of B over gases',
            BOTH,
            'B summed over gases.',
            lambda b: _sum_gases(_B(b)),
        ),
        ReleaseObject(
            'ndom',
            'Domestic direct + indirect emissions, total GHGs',
            INDICATOR,
            C,
            KG_PER_USD,
            PRODUCER,
            'ndom = sum of Mdom over gases',
            BOTH,
            'Mdom summed over gases.',
            lambda b: _sum_gases(_Mdom(b)),
        ),
        ReleaseObject(
            'n',
            'Direct + indirect emissions, total GHGs',
            INDICATOR,
            C,
            KG_PER_USD,
            PRODUCER,
            'n = sum of M over gases',
            BOTH,
            'M summed over gases.',
            lambda b: _sum_gases(_M(b)),
        ),
        ReleaseObject(
            'nimp',
            'Import emission factors, industry use, total GHGs',
            INDICATOR,
            C,
            KG_PER_USD,
            PORT,
            'nimp = sum of Mimp over gases',
            BOTH,
            'Mimp summed over gases.',
            lambda b: _sum_gases(_Mimp(b)),
        ),
        ReleaseObject(
            'nimp_fd',
            'Import emission factors, final use, total GHGs',
            INDICATOR,
            C,
            KG_PER_USD,
            PORT,
            'nimp_fd = sum of Mimp_fd over gases',
            BOTH,
            'Mimp_fd summed over gases.',
            lambda b: _sum_gases(_Mimp_fd(b)),
        ),
        # --- output and final demand ---
        ReleaseObject(
            'q',
            'Commodity output',
            C,
            '',
            USD,
            PRODUCER,
            'q = Ldom ynab',
            BOTH,
            'Output of each commodity by US producers.',
            _q,
        ),
        ReleaseObject(
            'ydom',
            'Final consumption from US producers',
            C,
            '',
            USD,
            PRODUCER,
            'ydom',
            CEDA,
            'Households, investment and government buying from US producers. No '
            'exports.',
            lambda b: _final_demand(b).y_c_d,
        ),
        ReleaseObject(
            'yimp',
            'Final consumption from imports',
            C,
            '',
            USD,
            PORT,
            'yimp',
            CEDA,
            'Households, investment and government buying imports.',
            lambda b: _final_demand(b).y_c_m,
        ),
        ReleaseObject(
            'ynab',
            'Final demand on US producers',
            C,
            '',
            USD,
            PRODUCER,
            'ynab = ydom + exports',
            CEDA,
            'Final consumption from US producers plus exports.',
            _ynab,
        ),
        ReleaseObject(
            'exports',
            'Exports',
            C,
            '',
            USD,
            PRODUCER,
            'exports = ynab - ydom',
            CEDA,
            'Exports of each commodity, as balanced in the multi-regional model.',
            _exports,
        ),
        # --- final users ---
        ReleaseObject(
            'e_fd',
            'Final user direct emissions',
            GAS,
            '',
            KG,
            '',
            'e_fd',
            BEDROCK,
            'Emissions of US final users themselves, not of any commodity they '
            'buy: vehicles, home fuel use, septic systems, refrigerants. Not part '
            'of E.',
            _household,
        ),
        # --- margins ---
        ReleaseObject(
            'n_margin',
            'Margin direct + indirect emissions, total GHGs',
            INDICATOR,
            C,
            KG_PER_USD,
            PRODUCER,
            'n_margin = n_dm A_margin',
            BOTH,
            'Emissions of the domestic trade and transport margins on each dollar '
            'of a commodity bought at producer price, including emissions abroad '
            'in the margin services\' supply chains. n_dm is n without US '
            'operators\' international air and water CO2, which serves no '
            'domestic margin. phi n_margin gives the margin emission factor per '
            'purchaser dollar. For electricity (221100) it is the emissions of '
            'delivery (42ELEC).',
            _n_margin,
        ),
        ReleaseObject(
            'phi',
            'Producer share of purchaser price',
            C,
            '',
            USD_PER_USD,
            'producer / purchaser',
            'phi[j] = 1 / (1 + sum over i of A_margin[i, j])',
            BEDROCK,
            'Producer value per dollar of each commodity at purchaser price. '
            'Multiplying a factor per producer dollar by phi gives it per '
            'purchaser dollar.',
            _phi,
        ),
        # --- import shares ---
        ReleaseObject(
            'import_shares',
            'Import shares by country',
            'commodity x country',
            '',
            'share',
            PORT,
            'CountryShare = imports of the commodity from the country / US '
            'imports of the commodity',
            CEDA,
            'Where US imports of each commodity come from: each country\'s share '
            'of the commodity\'s imports, industry and final use together. Shares '
            'sum to 1 for each commodity.',
            _import_shares,
        ),
    ]
    return sorted(objects, key=lambda obj: obj.name.lower())
