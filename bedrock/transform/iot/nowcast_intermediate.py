"""Step 3 of the nowcast build: the Use table's intermediate block.

Full treatment in ``bedrock/analysis/nowcasting/intermediate_estimation_plan.md``;
this module is `#497 <https://github.com/cornerstone-data/bedrock/issues/497>`_
as scoped there, and the measurements behind every number quoted below live in
``bedrock/analysis/nowcasting/intermediate_structure_drift.py``.

Three moves, in order
---------------------

1. **Seed** from ``Use_SUT_Framework_2017_DET`` -- the published 2017 detail Use
   SUT interior, 402 commodities x 402 industries. Native SUT, native
   **purchaser** value, native **before** redefinitions, all three in one
   object, which is why the seed is the SUT workbook and not
   ``load_2017_Utot_before_redef_usa``. Seed from the **dollar** matrix, not
   from ``A``: going ``A -> U`` via ``U ~ A @ diag(x)`` discards the rounding
   and the negative-clipping baked in when ``A`` was built.
2. **Carry** each column's shares on the commodity price ratio,
   ``(p_c(t) / p_c(2017)) ** theta``, then renormalise the column back to one.
3. **Control** each column to :func:`intermediate_column_control`, so the block
   arrives at the right level rather than at 2017's.

Only the shares are estimated. Steps 2 and 3 are a per-column rescale of a
column-normalised object, so the level and the structure never mix.

⚠️ theta is a parameter, and 1.0 is not obviously right
--------------------------------------------------------

What ``theta`` is mechanically -- a scalar exponent on a commodity deflator, one
per span, and the ``theta = 1 - sigma`` reading of it -- is documented in
``bedrock/analysis/nowcasting/About_the_price_carry.md``.

``theta = 1`` is #497 as written -- a nominal share carried in full on its own
price movement, which assumes zero substitution. ``theta = 0`` is a frozen
``A``. Fitted per year on the published summary panel (``--theta`` on the drift
diagnostic) it is **negative in the target years**:

==== ==== ==== ==== ==== ===== =====
2018 2019 2020 2021 2022 2023  2024
==== ==== ==== ==== ==== ===== =====
0.75 0.75 1.00 0.50 0.25 -0.25 -0.50
==== ==== ==== ==== ==== ===== =====

so at 2023-24 the frozen structure scores *better* when shares are moved
**against** their own price movement. The detail benchmark span 2012->2017 still
fits 1.00, so the disagreement is regime rather than code.

⚠️ **The fitted regime was the default and is not any more (2026-09-26).**
:func:`default_theta` now returns **1.0** -- #497 as written -- and the
two-regime rule fitted on 78 non-nested summary spans is kept, runnable, as
:func:`fitted_regime_theta` behind ``use_fitted_summary_regime_theta``. The
deflator is unchanged: the full purchaser one, producer price ratio times
:func:`margin_rate_factor`, with ``margins=False`` still available for the
producer-only leg.

Read :func:`default_theta` for the argument. In one line: the fit's headline
predictor is **96.2% collinear** with "the target year's summary panel
incorporates neither the 2022 Economic Census nor AIES", so R² 0.613 cannot tell
substitution from a panel that stopped taking in source data -- and all 30
surge-crossing spans end inside that region.

⚠️ **The old headline was that the carry barely matters in this regime**, on the
0.59% median gain of the *best* theta over a frozen ``A`` across the surge
against 5.44% off it. That reads the wrong quantity. Across the surge the best
theta **is** ~frozen, so the gain over frozen is small by construction; the
*penalty* for moving away from it is not. theta = 1 costs **+0.49%** over
2018-2021 and **+12.82%** over 2022-2024 -- and the 2022-2024 figure is
disagreement with the years #1013 measured $387bn of mix error in, on a panel
whose own drift against census doubles across exactly the same span.

The price index is an *industry* index used on commodity rows
-------------------------------------------------------------

bedrock publishes :func:`~bedrock.transform.iot.derived_price_index
.derive_industry_price_index`, a detail **industry** price index, and #497 asks
for a commodity one. At BEA detail the two code lists are the same 398 codes
plus four each way, and the detail Make table is near-diagonal, so an industry
code's deflator is that commodity's deflator. The four commodity rows with no
industry counterpart -- :data:`UNPRICED_COMMODITIES` -- are held at 1.0 rather
than given a borrowed index; see there for why that is the right answer and not
a gap.

The column control
------------------

``T005[j] = GO_producer[j] - VAPRO[j]``, exact in the published table to $1M on
$34T (measured: 34,468,127 against 34,468,114, and no industry off by more than
1). Both sides are observed annually, from
:mod:`bedrock.transform.iot.derived_intermediate_and_value_added`, which
allocates BEA's ``UGO205-A``/``UVA205-A``/``UII205-A`` underlying-industry
tables down to the 402 detail industries. Its ``VAPRO`` reproduces
``UVA205-A``'s line totals exactly and the published 2017 detail ``VAPRO``
column to 0.89 million USD; ``T005`` is taken there as the residual
``GO - VAPRO``, so the control and :func:`vapro` satisfy T1 by construction.

The control is read off that module rather than differenced here, so the two
agree to the floating-point bit.

✅ **Aggregated to summary and scored against the published summary ``T005``**
(``column_control`` on the drift diagnostic), the control is within
**0.00007% economy-wide** and **0.00023% weighted MAE by industry** in every
year 2018-2024, worst summary industry 0.003%. The superseded frozen-ratio seed
scored 0.2-2.3% and 2.5-8.0% on the same two columns, with ``GSLG`` state and
local government 18.3% low at 2022.

⚠️ **That is a consistency check, not an independent validation.**
``UII205-A``/``UVA205-A`` and the summary Use SUT's ``T005`` are the same BEA
estimate published two ways. What it establishes is that the 191-line to detail
allocation adds back correctly, so the control *is* BEA's published ``T005``
rather than an approximation of it -- not that BEA's number was tested against
a second source.

⚠️ **The remaining ``G*`` defect is
`#578 <https://github.com/cornerstone-data/bedrock/issues/578>`_ and this does
not touch it.** What is fixed here is the government column *total*. #578 is the
commodity *mix* inside the ``G*`` columns, sourced from Census
``govslocalfin``'s function x object split, and sequenced later.

⚠️ **Do not let the control leak into the sourcing argument.** Having the column
total for free is precisely why a candidate source that supplies only a column
total supplies nothing to this step -- ``T31005`` included.

⚠️ Step 5 does NOT overwrite all of this
----------------------------------------

An earlier draft of this docstring said it did. It does not, and the difference
decides how much weight :func:`vapro` carries.

What Step 5 imposes, from :mod:`bedrock.transform.iot.nowcast_targets`:

===== ===================================== ==========================
T1    ``T005 + VAPRO = GO_producer``        **hard, real, 2017-2024**
T18   ``VAPRO`` per industry                **hard, real, 2017-2024**
T4    ``V00100`` by industry group          soft, ``PLACEHOLDER``
T6    ``T00TOP``/``T00SUB`` economy-wide    soft, ``PLACEHOLDER``
T5    ``T00OTOP``, ``V00300``               **deliberately not imposed**
===== ===================================== ==========================

⚠️ **T1 pins the column's sum, not its split.** It says intermediate plus all
five value-added rows equal gross output; it says nothing about where the line
between them falls.

✅ **T18 pins the split, as of 2026-08-26.** It is the value-added half of the
same column, sourced from ``UVA205-A`` -- the sibling of the ``UGO305-A``
behind T1 -- so ``T005`` is now determined per industry rather than left as the
place income-side error lands. This is what the last paragraph of this section
predicted would be needed; it now exists.

⚠️ Within value added the split is still pinned only by T4 and T6 -- both soft,
both still placeholders, and ``va_row_targets`` reads their values off
``published_2017_panel`` after ``del year``, so they carry no annual movement.

⚠️ **T5 is unimposed on purpose, and that is now load-bearing**: ``T00OTOP``
and ``V00300`` "enter the balance as seed only, which is the price of the test
being worth running" -- the income side is held back so GDP stays out-of-sample
evidence. With T18 fixing the column total, leaving ``V00300`` free is also
what makes it the row that absorbs the residual, which is where the model wants
its error: gross operating surplus is **$7.873T** in 2017 and appears in no
``A``, no ``L`` and no emission factor.

So the claim that survives is the narrow one: Step 5 re-solves the
``T00TOP``/``T00SUB`` **wedge**. §The column control's argument assumed
``VABAS`` arrived from Step 2; what arrives instead is an observed ``VAPRO``,
which pins the ``T005``/``VAPRO`` split that T1 alone leaves free.

⚠️ **This supplies ``VAPRO``, not ``VABAS``, and Step 2 is still unbuilt.**
``VAPRO`` is value added at producer prices -- the whole column below ``T005``,
taxes and subsidies on products included. Step 2 owes the *split* of it across
the five value-added rows, and T4/T6 remain soft placeholders reading 2017
values off ``published_2017_panel``. What has changed is that there is now a VA
level for every year 1997-2024 rather than for 2017 alone, so the balance can
run on 2024.

⚠️ **The estimand here is still the column shape**, and the shape is untouched:
it is seeded, carried and renormalised before the control is applied, so the
control rescales a column without moving one share within it.
"""

from __future__ import annotations

import functools
from pathlib import Path

import numpy as np
import pandas as pd

from bedrock.extract.iot.constants import GCS_USA_SUP_DIR
from bedrock.extract.iot.io_2017 import (
    LOCAL_USA_SUP_DIR,
    SUMMARY_SUT_MAPPING,
    _load_2017_detail_supply_use_usa,
    _load_benchmark_detail_supply_use_usa,
)
from bedrock.transform.iot.derived_intermediate_and_value_added import (
    derive_detail_intermediate_inputs,
    derive_detail_value_added,
)
from bedrock.transform.iot.derived_price_index import derive_industry_price_index
from bedrock.utils.config.usa_config import get_usa_config
from bedrock.utils.economic.units import MILLION_CURRENCY_TO_CURRENCY
from bedrock.utils.io.gcp import load_from_gcs
from bedrock.utils.taxonomy.bea.matrix_mappings import (
    USA_BENCHMARK_DETAIL_SUT_YEARS,
)
from bedrock.utils.taxonomy.bea.v2017_commodity import USA_2017_COMMODITY_CODES
from bedrock.utils.taxonomy.bea.v2017_industry import USA_2017_INDUSTRY_CODES
from bedrock.utils.taxonomy.mappings.bea_v2017_commodity__bea_v2017_summary import (
    load_bea_v2017_commodity_to_bea_v2017_summary,
)

#: The benchmark the structure is seeded from. Typed as a benchmark year because
#: the margin leg reads the detail Supply table here, which BEA publishes only
#: for 2007, 2012 and 2017.
SEED_YEAR: USA_BENCHMARK_DETAIL_SUT_YEARS = 2017

#: Years this step can be built for. Bounded by
#: ``BEA_Detail_GrossOutput_IO_<year>``, extracted for 2017-2024; the price
#: index runs to 2025 and is not the binding constraint.
INTERMEDIATE_YEARS = tuple(range(2017, 2025))

#: Commodity rows with no detail industry of the same code, and so no entry in
#: the industry price index. Their carry factor is held at **1.0**.
#:
#: This is not a coverage gap to be filled by borrowing a neighbour's index --
#: none of the four is a produced good with a price:
#:
#: ``S00300``  Noncomparable imports
#: ``S00401``  Scrap
#: ``S00402``  Used and secondhand goods
#: ``S00900``  Rest of the world adjustment
#:
#: ``S00900`` is an accounting bridge outright. ``S00401``/``S00402`` are
#: residual flows whose value is set by what is discarded rather than by a
#: quoted price, and BEA publishes no deflator for either. Holding them at 1.0
#: says the carry has nothing to contribute on these rows, which is true.
UNPRICED_COMMODITIES = ('S00300', 'S00401', 'S00402', 'S00900')

#: #497 as written: the nominal share carried in full on its own price ratio.
#: ⚠️ **Not the default any more** -- kept as the name for what #497 specified,
#: so a caller can ask for it explicitly and the two can be scored against each
#: other. :func:`default_theta` is what the build uses.
THETA_497 = 1.0

#: Commodities with no short-run substitute, held at :data:`THETA_497` rather
#: than at :func:`default_theta` (#891, #997).
#:
#: ⚠️ **theta is not "how much price movement to allow" -- it is which of two
#: things is held fixed.** ``theta = 1`` freezes the **real** input mix and lets
#: the nominal share move with price; ``theta = 0`` freezes the **nominal**
#: share, which says real quantities moved inversely to price by the full
#: amount. For a commodity an industry cannot do without, the second is a
#: quantity response that did not happen, and the model books it as structural
#: change.
#:
#: ✅ **Measured, not assumed.** MECS 2018 -> 2022 fits theta on manufacturing's
#: own within-energy expenditure shares against its own published prices:
#: **0.976** from Table 7.10's published expenditure and **1.091** from
#: Table 3.2 x 7.2 reconstructed, two routes that share no arithmetic.
#: Manufacturing is the *most* substitutable case in the table -- a boiler can
#: move between gas, distillate and coal -- so a contractor's excavator or a
#: carrier's tractor unit, which cannot switch at all, sits at 1.0 or above.
#: The manufacturing fit is a lower bound for the rest.
#:
#: ⚠️ **This only reaches cells no survey answered.**
#: :func:`composed_seed_and_observed` zeroes theta wherever a survey spoke, and
#: on these rows that is 59-84% of the mass, all of it manufacturing. So the
#: pin lands on the remaining $279.6bn -- 31% government, 17% special
#: industries, 15% construction, 14% trade, 5% transport -- without naming a
#: sector. Those are exactly the buyers with the least room to substitute and
#: the ones no fuel survey observes.
#:
#: ``324199`` other petroleum and coal products is **deliberately excluded**:
#: it carries asphalt, lubricants and waxes, which are not combusted and are
#: substitutable, and MECS's 1.087 for it is measured on coal coke alone.
INDISPENSABLE_COMMODITIES = ('211000', '212100', '221100', '221200', '324110')

#: The electricity row, priced on EIA when its output is rebased on EIA; see
#: :func:`commodity_price_factor`.
ELECTRICITY_COMMODITY = '221100'

#: Oil and gas extraction, and the electric columns whose purchases of it can be
#: held on EIA-923; see :func:`electric_gas_cells`.
GAS_COMMODITY = '211000'
ELECTRIC_GAS_BUYERS = ('221100', 'S00101', 'S00202')

#: The scrap row, which :data:`UNPRICED_COMMODITIES` leaves at a factor of 1.0.
SCRAP_COMMODITY = 'S00401'

#: The last Economic Census the materials seed reads. Past it the seed holds the
#: census mix at this year's dollars.
LAST_MATERIALS_CENSUS = 2022

#: The census-measured scrap buyers and the BLS PPI that prices what each one
#: buys (#768).
#:
#: ⚠️ **The census seeds the scrap row and then holds it.** ``materials_seed``
#: writes the metal-scrap cells, and after :data:`LAST_MATERIALS_CENSUS` it
#: holds the 2022 dollars flat. Because the cells are observed, the price carry
#: is off, and scrap has no BEA price index to carry on in any case. Against
#: 2022, iron and steel scrap is at 0.906 in 2023 and 0.844 in 2024.
#:
#: These five columns buy **86.4%** of the 2022 row: steel 77.0%, aluminum
#: 9.5%. ``3314xx`` and ``331520`` buy copper or mixed nonferrous scrap and are
#: left held: copper base scrap (``WPU102301``) barely moved (0.988, 1.062), so
#: pricing it changes no column by 0.5%. Paper's scrap is not census-measured
#: and is handled separately, in :data:`BENCHMARK_SCRAP_PPI_BY_BUYER`.
#:
#: ⚠️ **What this does to the other inputs, and so to the EF.** The column
#: total is set by the gross-output control, so a smaller scrap share raises
#: every other input's share of the column: steel mills' by x1.084 in 2024.
#: Scrap is not a Cornerstone commodity, so this moves dollars from a
#: zero-emission input to priced ones and raises the buyer's indirect EF by
#: about that factor. It assumes the fixed total is right: a cheaper input
#: should partly show up as wider value added instead, which only holds if
#: BEA's value added for the year captured it.
#:
#: ❌ ``WPU10230103`` is yellow brass scrap, not aluminum, and ``WPU1017`` is
#: steel mill products, not scrap. Both are easy to mistake for these.
SCRAP_PPI_BY_BUYER = {
    '331110': 'WPU1012',  # iron and steel mills and ferroalloy
    '331200': 'WPU1012',  # steel products from purchased steel
    '331510': 'WPU1012',  # ferrous metal foundries
    '331314': 'WPU102302',  # secondary smelting and alloying of aluminum
    '33131B': 'WPU102302',  # aluminum products from purchased aluminum
}

#: Scrap buyers whose ``S00401`` cell is BEA's 2017 value, not a census
#: measurement, and the PPI that prices it (#768).
#:
#: ⚠️ **The census measures metal scrap only.** Its five scrap material codes
#: are iron and steel, aluminum, copper, precious metals and other nonferrous;
#: it has no wastepaper code. So the paper columns' scrap is BEA's 2017
#: wastepaper, which the materials seed only rescales with the rest of the
#: column: 322130's is $2.355bn in 2017 and $2.367bn in 2022. That rescaling
#: used to flag the cell observed, which switched its price carry off in every
#: year and left wastepaper at 2017 dollars through 2024.
#:
#: :func:`composed_seed_and_observed` now clears that flag, and
#: :func:`carried_column_shares` sets the cell's dollars to **measured quantity
#: times price**, from 2017 in every year: BEA's 2017 value times US mills'
#: recovered-paper consumption (:data:`RECOVERED_PAPER_CSV`) times recyclable
#: paper's PPI (``WPU0912``), both relative to 2017.
#:
#: ⚠️ **Not price alone.** Mills do not swap recovered for virgin fiber with
#: the price in any one year: consumption stays within 0.94-1.00 of 2017 while
#: the price runs from 0.45 (2019, China's import ban) to 1.08. A price-only
#: carry at theta = 1 would book the price swing as a swing in how much of the
#: mill's inputs is scrap. These five columns buy 7.3% of the 2022 row.
BENCHMARK_SCRAP_PPI_BY_BUYER = {
    '322110': 'WPU0912',  # pulp mills
    '322120': 'WPU0912',  # paper mills
    '322130': 'WPU0912',  # paperboard mills
    '322230': 'WPU0912',  # stationery product manufacturing
    '322299': 'WPU0912',  # all other converted paper products
}

#: US recovered paper from FAOSTAT's forestry domain (item "Recovered paper",
#: bulk file ``Forestry_E_Americas``, retrieved 2026-09-28): production,
#: imports and exports in tonnes. Apparent consumption, production + imports -
#: exports, stands in for AF&PA's mill consumption, which is behind a
#: subscription. Its year-on-year changes match the ones AF&PA publishes
#: (2020-21: +4.1% against +3.9%; 2023-24: +4.4% against +4.1%); its level
#: runs about 3 Mt below AF&PA's, and only the index is used.
#:
#: ⚠️ FAO's 2017 production equals its 2016 figure to the tonne, so it was
#: probably carried forward. Interpolating 2016-2018 moves 2017 consumption by
#: 0.3%, which is left as a known limitation rather than edited.
RECOVERED_PAPER_CSV = (
    Path(__file__).resolve().parents[2]
    / 'extract'
    / 'external_data'
    / 'FAOSTAT_recovered_paper_USA.csv'
)

#: Annual averages of the three scrap PPIs, from the BLS public API v2 (period
#: ``M13``), retrieved 2026-09-28. Titles checked against the BLS ``wp.item``
#: list: ``10 12`` iron and steel scrap, ``10 2302`` aluminum base scrap,
#: ``09 12`` recyclable paper. Sourced as a small CSV, not an extractor: three
#: series, eight years.
SCRAP_PPI_CSV = (
    Path(__file__).resolve().parents[2]
    / 'extract'
    / 'bls'
    / 'data'
    / 'bls_ppi_scrap_annual.csv'
)


def _require_year(year: int) -> None:
    if year not in INTERMEDIATE_YEARS:
        raise ValueError(
            f'no intermediate seed for {year}; gross output is extracted for '
            f'{INTERMEDIATE_YEARS[0]}-{INTERMEDIATE_YEARS[-1]}'
        )


@functools.cache
def _use_sut_detail_2017() -> pd.DataFrame:
    """The published 2017 detail Use SUT workbook sheet, million USD."""
    return _load_2017_detail_supply_use_usa('Use_SUT_detail')


def benchmark_intermediate() -> pd.DataFrame:
    """The 2017 detail Use SUT interior, commodity x industry, USD.

    ⚠️ **The seven negative cells are kept.** They are in the published table
    and they are not errors; clipping them would make the seed disagree with its
    own source on the one property that distinguishes a dollar matrix from a
    reconstructed one.
    """
    workbook = _use_sut_detail_2017()
    missing_rows = [c for c in USA_2017_COMMODITY_CODES if c not in workbook.index]
    missing_columns = [i for i in USA_2017_INDUSTRY_CODES if i not in workbook.columns]
    if missing_rows or missing_columns:
        raise KeyError(
            f'2017 detail Use SUT is missing {len(missing_rows)} commodity rows '
            f'{missing_rows[:5]} and {len(missing_columns)} industry columns '
            f'{missing_columns[:5]}'
        )
    interior = workbook.reindex(
        index=list(USA_2017_COMMODITY_CODES),
        columns=list(USA_2017_INDUSTRY_CODES),
    ).astype(float)
    interior.index.name = 'commodity'
    interior.columns.name = 'industry'
    return interior * MILLION_CURRENCY_TO_CURRENCY


def commodity_price_factor(year: int, base: int = SEED_YEAR) -> pd.Series:
    """``p_c(year) / p_c(base)`` on the 402 detail commodity rows.

    The industry price index read commodity-for-commodity; see the module
    docstring. :data:`UNPRICED_COMMODITIES` come back as exactly 1.0.

    ⚠️ **Electricity follows EIA when its output does.** With
    ``rebase_utility_gross_output_on_eia`` on, ``221100``'s output moves on EIA
    volume x published price, so its carry takes the same price: EIA's average
    retail price (:func:`~.eia_utility_go_adjustment.retail_price_index`).
    BEA's index runs 16% above it in 2021-22 and falls 8.5% into 2023 while
    EIA's rises 2.6%; carrying the unseeded electricity cells (trade, most
    services, government) on BEA's index while the row's supply follows EIA
    pulled them down 11 points in 2023 against the price the row is built on.
    Outside the EIA span the BEA index stays.
    """
    price_index = derive_industry_price_index()
    price_index.index = price_index.index.astype(str)
    for needed in (year, base):
        if needed not in price_index.columns:
            raise ValueError(
                f'no price index for {needed}; available '
                f'{int(price_index.columns.min())}-{int(price_index.columns.max())}'
            )
    now = price_index[year].reindex(list(USA_2017_COMMODITY_CODES))
    then = price_index[base].reindex(list(USA_2017_COMMODITY_CODES))
    factor = now / then.where(then != 0, np.nan)
    factor = factor.replace([np.inf, -np.inf], np.nan).fillna(1.0)
    unexpected = [
        code for code in factor.index[now.isna()] if code not in UNPRICED_COMMODITIES
    ]
    if unexpected:
        raise KeyError(f'no price index for priced commodities: {unexpected}')
    if get_usa_config().rebase_utility_gross_output_on_eia:
        from bedrock.transform.iot.eia_utility_go_adjustment import (  # noqa: PLC0415
            CONTROLLED_YEARS as EIA_YEARS,
        )
        from bedrock.transform.iot.eia_utility_go_adjustment import (  # noqa: PLC0415
            retail_price_index,
        )

        if year in EIA_YEARS and base in EIA_YEARS:
            factor[ELECTRICITY_COMMODITY] = retail_price_index(
                year
            ) / retail_price_index(base)
    factor.index.name = 'commodity'
    return factor.astype(float)


#: The summary Supply workbook the margin leg reads, for **every** year.
#:
#: Since #1157 ``_load_usa_summary_sut`` reads this workbook for every year too.
#: Before that it pinned 2017-2022 to the legacy workbook, which would have taken
#: a *ratio* of two years' numerator and denominator off different vintages.
#: Measured: the two vintages disagree by a median 0.50pp on 2020's
#: margin rates and 1.20pp on 2022's. ✅ They agree **exactly** on 2017 -- BEA
#: does not revise the benchmark year -- so reading one vintage throughout costs
#: nothing at the base and removes the seam at the target.
SUMMARY_SUPPLY_VINTAGE = SUMMARY_SUT_MAPPING['Supply_summary']

#: The years :data:`SUMMARY_SUPPLY_VINTAGE` carries a sheet for, and so the years
#: the margin leg of the deflator exists at all. 1997-2024, contiguous. The 2026
#: update's workbook adds 2025; it stays out until the nowcast reaches 2025 (#707).
#:
#: ⚠️ **This is a separate constraint from :data:`INTERMEDIATE_YEARS`**, which is
#: bounded by gross output. They happen to agree at the right-hand end today, so
#: nothing is blocked; a 2025 build (#707) would reach a year with a gross output
#: parquet and no published Supply table, and :func:`margin_rate_factor` refuses
#: rather than carrying a stale or silently-1.0 margin rate into the deflator.
MARGIN_YEARS = tuple(range(1997, 2025))

#: The valuation columns of a Supply table: basic, margins, net product taxes.
#: ``T016 = T013 + T014 + T015``, so ``T014`` is the margins alone rather than a
#: running subtotal.
SUPPLY_VALUATION_COLUMNS = ('T013', 'T014', 'T015')

#: The years the fitted regime splits on: a span that starts at or before 2021
#: and ends at or after 2022 crosses the 2021-22 price surge.
PRICE_SURGE = (2021, 2022)

#: theta on a span that does **not** cross the surge, and on one that does.
#: Fitted on 78 non-nested summary spans (``--regime`` on the drift diagnostic),
#: not on the seven the build runs. ⚠️ **No longer the default** -- see
#: :func:`default_theta` and :func:`fitted_regime_theta`.
THETA_OFF_SURGE = 0.75
THETA_ACROSS_SURGE = 0.0


def default_theta(year: int, base: int = SEED_YEAR) -> float:
    """The build's exponent: **1.0**, unless the fitted regime is asked for.

    ⚠️ **theta = 1 is not "allow more price movement" -- it is the setting that
    holds the REAL input mix fixed.** ``theta = 0`` holds the *nominal* share
    fixed, which asserts real quantities fell by the full amount the price rose.
    Where that did not happen the model books the difference as structural
    change, and the goal is to smooth structural change except where it is
    justified. So 1.0 is the prior and a departure below it is a claim that a
    buyer substituted, which needs evidence for that buyer.

    It is also the continuity position: USEEIO effectively assumes 1.0 for the
    whole table, bedrock v0.3 does the same for years it does not scale on the
    summary panel, and it is #497 as originally written
    (:data:`THETA_497`). The fitted regime was the newer thing.

    Why the fit was retired
    -----------------------

    :func:`fitted_regime_theta` scores 0.613 R² on "does the span cross the
    2021-22 surge". Three findings took it out of the default:

    ⚠️ **1. The binary is 96.2% collinear with "the target year's panel is
    stale".** Of 78 spans, **75 are classified identically** by "crosses the
    surge" and by "ends at or after 2022" -- the only three that separate them
    are 2022->23, 2022->24 and 2023->24. BEA's summary panel incorporates
    neither the 2022 Economic Census nor AIES 2023/2024, so R² 0.613 supports
    "buyers substitute across a price surge" and "the panel stopped
    incorporating source data" **equally well**, and all 30 surge-crossing
    spans end in the unreliable region.

    ⚠️ **2. Prices reversed after 2022 and the fit did not.** The cumulative
    price factor falls from 2022 to 2024 on three of the four energy rows --
    petroleum 1.945 -> 1.431, electricity 1.368 -> 1.221, gas 1.520 -> 1.414 --
    yet the penalty for theta = 1 nearly **doubles**, 7.57% -> 14.12%. Any
    price-based mechanism predicts 2024 should look *more* like the off-surge
    years than 2022 does. What does track the penalty is #1013's measured drift
    of BEA detail against census: 2.3% / 6.1% / 7.9%, which also doubles.

    ⚠️ **3. Its gradient runs off the end of the interpretable range.** The
    seven target spans fit to **-0.50** -- nominal shares moving *against* their
    own price, which is not a mechanism anyone has proposed. A monotone
    preference pointing outside the interpretable range is not evidence inside
    it either.

    ✅ **And where the panel is sound, 1.0 is free.** Scored on the full grid,
    theta = 1 costs **+0.49%** median over 2018-2021, where the panel rests on
    the 2017 benchmark plus ASM. The +12.82% it costs over 2022-2024 is
    disagreement with the years #1013 exists to correct.

    ⚠️ **What this gives up, stated plainly.** On the summary harness no single
    constant beats the two-regime splice (0.5262 against 0.5319 for the best
    constant, 0.25), and 1.0 sums to 0.5610 -- **5.5% worse than the best
    constant**. If the summary panel is taken as ground truth for 2022-2024 this
    change is a regression. The case rests on it not being ground truth there.

    Pass ``theta`` explicitly, or set ``use_fitted_summary_regime_theta``, to get
    the old behaviour back for comparison.
    """
    if get_usa_config().use_fitted_summary_regime_theta:
        return fitted_regime_theta(year, base)
    _ = base  # the prior does not depend on the span
    return THETA_497


def fitted_regime_theta(year: int, base: int = SEED_YEAR) -> float:
    """The two-regime rule fitted on the summary panel. ⚠️ **Retired as the default.**

    Kept runnable so the choice can be scored rather than argued, and because the
    fit's own findings are worth preserving -- read :func:`default_theta` for why
    it is no longer what the build uses.

    ⚠️ **theta is not a constant and it is not a function of elapsed time.**
    Fitted on all 78 summary spans with a base of 2012 or later -- non-nested,
    so span length, cumulative inflation and price dispersion are separable
    rather than all moving with the calendar -- the single best predictor is
    whether the span **crosses the 2021-22 price surge**: R^2 0.61 on that
    binary alone, against 0.14 on elapsed years and **0.014 on relative-price
    dispersion**, which was the candidate §Inflation named and which this rules
    out. Adding elapsed years to the regime binary moves its coefficient to
    0.002 and its R^2 not at all.

    Off the surge theta fits 0.755 and here rounds to :data:`THETA_OFF_SURGE`;
    across it 0.141, and here rounds to :data:`THETA_ACROSS_SURGE` -- a frozen
    ``A`` -- rather than to the seven target spans' own fitted values, which run
    to -0.50. Two reasons for rounding up to zero: a negative theta says nominal
    shares move *against* their own price, which is not a mechanism anyone has
    proposed; and it buys almost nothing, because on surge-crossing spans the
    median gain of the best theta over a frozen ``A`` is **0.59%** of the score
    against **5.44%** off the surge. ⚠️ **In the regime this build targets the
    carry is worth well under one percent however theta is set** -- which is the
    real finding, and the reason not to fit it harder.

    ✅ **The one detail span is consistent**: 2012 -> 2017 does not cross the
    surge and fits 1.00 against the rule's 0.75 -- the right side, on a panel
    the rule was not fitted on.
    """
    crosses = base <= PRICE_SURGE[0] and year >= PRICE_SURGE[1]
    return THETA_ACROSS_SURGE if crosses else THETA_OFF_SURGE


@functools.cache
def _summary_supply(year: int) -> pd.DataFrame:
    """One year's sheet of the summary Supply SUT, indexed by commodity code.

    Read off :data:`SUMMARY_SUPPLY_VINTAGE` for every year, the same workbook
    ``_load_usa_summary_sut`` reads since #1157.
    """
    supply = load_from_gcs(
        name=SUMMARY_SUPPLY_VINTAGE,
        sub_bucket=GCS_USA_SUP_DIR,
        local_dir=LOCAL_USA_SUP_DIR,
        loader=lambda pth: pd.read_excel(
            pth, sheet_name=str(year), skiprows=5, dtype={'Unnamed: 0': str}
        ),
    )
    supply = supply.set_index(supply.columns[0])
    supply.index = supply.index.astype(str).str.strip()
    supply.columns = supply.columns.astype(str).str.strip()
    return supply


def margin_rate(valuation: pd.DataFrame) -> pd.Series:
    """``mu_c = T014 / (T013 + T015)``: margins over **producer** value.

    ⚠️ **The denominator is producer value, not basic value.** BEA gross output
    is at producers' prices, so the price index this factor multiplies already
    carries the product-tax layer; dividing by ``T013`` alone would double-count
    that wedge -- a median 3.3% overstatement, and worst on exactly the rows
    that matter here (``315AL`` apparel 1.372 against 1.793).
    """
    parts = valuation.reindex(columns=list(SUPPLY_VALUATION_COLUMNS)).apply(
        pd.to_numeric, errors='coerce'
    )
    producer = parts['T013'] + parts['T015']
    rate = parts['T014'] / producer.where(producer != 0, np.nan)
    rate.index.name = 'commodity'
    return rate


def _require_margin_year(year: int) -> None:
    """Refuse a year the Supply vintage does not publish.

    ⚠️ **Silence would be the dangerous answer here.** A missing sheet that fell
    through to a factor of 1.0 would look exactly like "margins did not move",
    and a stale rate carried from the last published year would look like a
    measurement. Both would be invisible in the built block. So this raises, and
    the caller either waits for BEA or passes ``margins=False`` and says in
    writing that the deflator is the producer-price one.
    """
    if year not in MARGIN_YEARS:
        raise ValueError(
            f'no margin rate for {year}: {SUMMARY_SUPPLY_VINTAGE} publishes '
            f'{MARGIN_YEARS[0]}-{MARGIN_YEARS[-1]}. Pass margins=False to carry '
            f'on the producer price ratio alone, which is #497 as written and a '
            f'wrong deflator for a purchaser-valued cell.'
        )


def summary_margin_rate(year: int) -> pd.Series:
    """``mu_c`` on the BEA summary commodities, annually."""
    _require_margin_year(year)
    supply = _summary_supply(year)
    rows = [r for r in supply.index if r != 'IOCode' and not r.startswith('T0')]
    return margin_rate(supply.reindex(rows)).dropna(how='all')


def detail_margin_rate(year: USA_BENCHMARK_DETAIL_SUT_YEARS = SEED_YEAR) -> pd.Series:
    """``mu_c`` on the 402 detail commodities, benchmark years only.

    BEA publishes the Supply table at detail for 2007, 2012 and 2017 and at
    summary every year, which is the whole reason :func:`margin_rate_factor`
    takes its *level* from here and its *movement* from the summary parent.
    """
    supply = _load_benchmark_detail_supply_use_usa('Supply_detail', year)
    supply.columns = supply.columns.astype(str).str.strip()
    return margin_rate(supply.reindex(list(USA_2017_COMMODITY_CODES)))


@functools.cache
def _detail_to_summary_commodity() -> pd.Series:
    """Each detail commodity's summary parent."""
    mapping = {
        str(code): (parents[0] if isinstance(parents, list) else str(parents))
        for code, parents in load_bea_v2017_commodity_to_bea_v2017_summary().items()
    }
    parents = pd.Series(
        {code: mapping.get(code) for code in USA_2017_COMMODITY_CODES}, dtype=object
    )
    missing = list(parents.index[parents.isna()])
    if missing:
        raise KeyError(f'detail commodities with no summary parent: {missing}')
    parents.index.name = 'commodity'
    return parents


def margin_rate_factor(year: int, base: int = SEED_YEAR) -> pd.Series:
    """``(1 + mu_c(year)) / (1 + mu_c(base))`` on the 402 detail commodity rows.

    The margin leg of a *purchaser*-price deflator. A cell of this block is at
    purchaser value, so its price movement is the purchaser one; the industry
    price index supplies the producer leg and this supplies what is left.

    ⚠️ **The rate's level is detail-observed and only its movement is borrowed.**
    ``mu_c(year) = mu_c(base) * mu_parent(year) / mu_parent(base)`` -- the
    benchmark detail Supply table gives every commodity its own rate at
    ``base``, and the summary parent gives the annual movement, because detail
    Supply is published only for benchmark years. ✅ **Scored on the one span
    where both are observed** (2012, through the S0a panel), against the true
    detail factor and weighted by 2017 intermediate dollars: this rule is
    **0.756pp** off, taking the parent's factor down unchanged is **1.010pp**,
    and applying no factor at all is **1.818pp**. So the rule recovers about
    three-fifths of the movement and the simpler one about two-fifths.

    ⚠️ **Applied only to margin-receiving commodities.** For a trade or
    transport commodity ``T014`` is large and negative -- its margin is
    allocated away onto the goods it carries -- so ``mu`` runs to -0.94
    (``42``), -0.99 (``486``), and ``1 + mu`` is a near-zero denominator. Those
    rows are held at exactly 1.0. This costs almost nothing: in the
    purchaser-priced Use table they carry almost no intermediate dollars,
    precisely because their margins are sitting inside the goods rows.

    ⚠️ **This is a correctness fix, not a repair for theta.** It moves the carry
    factor a median 0.35pp on the receiving rows and it does **not** pull theta
    toward the detail panel's 1.00 -- it leaves it unmoved in six years of seven
    (§It was a competing explanation for theta).
    """
    now, then = _detail_margin_rate(year), _detail_margin_rate(base)
    factor = (1.0 + now) / (1.0 + then)
    receiving = (then > 0) & (now > -1)
    factor = factor.where(receiving, 1.0).replace([np.inf, -np.inf], 1.0).fillna(1.0)
    factor.index = pd.Index(list(USA_2017_COMMODITY_CODES), name='commodity')
    return factor.astype(float)


def _detail_margin_rate(year: int) -> pd.Series:
    """``mu_c`` at detail for any year: the benchmark level on the parent's movement.

    Exactly :func:`detail_margin_rate` at :data:`SEED_YEAR`, and elsewhere that
    same per-commodity level scaled by how much its summary parent's rate moved.
    """
    anchor = detail_margin_rate(SEED_YEAR)
    if year == SEED_YEAR:
        return anchor
    parents = _detail_to_summary_commodity()
    now = summary_margin_rate(year).reindex(parents.to_numpy()).to_numpy()
    then = summary_margin_rate(SEED_YEAR).reindex(parents.to_numpy()).to_numpy()
    movement = pd.Series(now / np.where(then == 0, np.nan, then), index=anchor.index)
    return anchor * movement


def commodity_deflator(
    year: int, base: int = SEED_YEAR, margins: bool = True
) -> pd.Series:
    """The purchaser-price ratio the column shares are carried on.

    ``[producer price ratio] x [margin-rate factor]``, per §Margins.2. Passing
    ``margins=False`` returns #497 as written -- the producer leg alone, which
    is the wrong deflator for a purchaser-valued cell and is kept only so the
    two can be scored against each other.
    """
    if margins:
        _require_margin_year(year)
        _require_margin_year(base)
    factor = commodity_price_factor(year, base)
    if margins:
        factor = factor * margin_rate_factor(year, base)
    factor.index.name = 'commodity'
    return factor.astype(float)


def vapro(year: int) -> pd.Series:
    """``VAPRO`` by industry, USD -- observed, from BEA's ``UVA205-A``.

    :mod:`bedrock.transform.iot.derived_intermediate_and_value_added` allocates
    BEA's annual value added by underlying industry down to the 402 detail
    industries. Its line totals reproduce ``UVA205-A`` exactly and its 2017
    column reproduces the published detail ``VAPRO`` to 0.89 million USD, so
    this is a read rather than a seed.
    """
    _require_year(year)
    industries = list(USA_2017_INDUSTRY_CODES)
    observed = derive_detail_value_added(year).reindex(industries)
    if observed.isna().any():
        missing = list(observed.index[observed.isna()])
        raise KeyError(f'no {year} value added for industries: {missing}')
    observed.index.name = 'industry'
    return observed * MILLION_CURRENCY_TO_CURRENCY


def intermediate_column_control(year: int) -> pd.Series:
    """``T005 = GO_producer - VAPRO`` by industry, USD.

    The column total the seeded block is scaled to. Read off
    :func:`~bedrock.transform.iot.derived_intermediate_and_value_added
    .derive_detail_intermediate_inputs` rather than differenced here, so the
    control and :func:`vapro` satisfy T1 to the floating-point bit.
    """
    _require_year(year)
    industries = list(USA_2017_INDUSTRY_CODES)
    control = derive_detail_intermediate_inputs(year).reindex(industries)
    if control.isna().any():
        missing = list(control.index[control.isna()])
        raise KeyError(f'no {year} intermediate inputs for industries: {missing}')
    control.index.name = 'industry'
    return control * MILLION_CURRENCY_TO_CURRENCY


def carry_shares(
    seed: pd.DataFrame, factor: pd.Series, theta: float | pd.DataFrame
) -> pd.DataFrame:
    """A dollar block's column shares moved on ``factor ** theta``, renormalised.

    The whole of what this step estimates, with no data-loading in it, which is
    why the wiring lives in :func:`carried_column_shares` and the arithmetic
    lives here.

    ``share[c, j] * factor[c] ** theta``, each column then divided by its own
    total. ``theta = 0`` returns the seed's shares untouched -- the frozen-``A``
    comparison every measurement in the plan is scored against.

    ⚠️ **Signs survive.** The factor is positive, so a negative seed cell stays
    negative and keeps its magnitude relative to the column.

    ⚠️ **An empty column and a cancelling one are not the same thing.** A column
    of all zeros -- ``4200ID`` customs duties and ``814000`` private households,
    which buy no intermediates -- has no structure to normalise and comes back
    all-zero. A column with real cells that happen to sum to zero *does* have
    structure and cannot be expressed as shares of it, so it raises rather than
    being flattened to the same all-zero answer.
    """
    populated = (seed != 0).any(axis=0)
    totals = seed.sum(axis=0)
    cancelling = list(totals.index[populated & (totals == 0)])
    if cancelling:
        raise ValueError(
            'seed columns have nonzero cells summing to zero, so they cannot be '
            f'renormalised into shares: {cancelling}'
        )
    live = populated
    aligned = factor.reindex(seed.index)
    shares = seed.loc[:, live] / totals[live]
    if isinstance(theta, pd.DataFrame):
        exponent = theta.reindex(index=seed.index, columns=shares.columns).fillna(0.0)
        carried = shares * np.power(aligned.to_numpy()[:, None], exponent.to_numpy())
    else:
        carried = shares.mul(aligned**theta, axis=0)
    renormalised = carried.sum(axis=0)
    degenerate = list(renormalised.index[renormalised.abs() < 1e-12])
    if degenerate:
        raise ValueError(
            'carried shares sum to zero for these industries, so the column '
            f'cannot be renormalised: {degenerate}'
        )
    out = pd.DataFrame(0.0, index=seed.index, columns=seed.columns)
    out.loc[:, live] = carried / renormalised
    out.index.name = 'commodity'
    out.columns.name = 'industry'
    return out


def composed_seed_and_observed(year: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    """The 2017 benchmark with each graded survey seed overlaid, and where they wrote.

    ``commodity x industry`` in USD, the same shape as
    :func:`benchmark_intermediate`, which is what this replaces as the thing
    :func:`carry_shares` starts from.

    **Only the shape is taken.** Every seed returns BEA's own 2017 cells moved
    on a survey *index*, and the block is rescaled again to ``GO - VAPRO`` in
    :func:`apply_column_control`. So the dollar level here is never the estimate
    - :func:`intermediate_column_control` is - and a seed changes *how a column
    divides*, nothing else.

    ==================  =======  =======================================
    block               columns  source
    ==================  =======  =======================================
    manufacturing           232  Economic Census materials, then the
                                 survey index on the non-materials cells
    services/transport      100  ``Census_SAS_Expenses`` / AIES
    agriculture              10  ERS
    utilities                 3  EIA 923 fuel receipts
    mining                    6  Economic Census materials, sector 21
    ==================  =======  =======================================

    The remaining 51 columns hold their 2017 structure, which says nothing
    observes their movement rather than that none happened.

    ⚠️ **The seeds are overlaid cell-wise, never added.** ``materials_seed``
    returns the *whole* manufacturing column, renormalised to its 2017 total;
    ``nonmaterial_seed`` returns only the **23 non-materials rows**. Adding them
    double-counts those rows - it put ``334111`` 55% above the benchmark at 2017,
    where every seed must be the identity. Non-materials is written second and
    wins on the rows it covers, because there its movement is the survey index
    while ``materials_seed``'s is only the column renormalisation.

    ⚠️ **Rows a seed does not carry keep their benchmark value**, which is why
    each overlay is assigned on ``seed.index`` rather than reindexed to 402.
    Reindexing filled the uncovered rows with ``NaN`` and made the grand total
    ``NaN``.

    ⚠️ **Trade is deliberately absent.** ``trade_expense_supplement.trade_seed``
    exists and is a **no-go**: graded on the benchmark holdout it is a wash, and
    it tracks where ``N`` is not. It is the seed most likely to be wired in by
    reflex, because it is built and it imports.

    ⚠️ **Mining seeds six of its eight columns.** ``213111`` and ``21311A``
    support activities are held: well drilling and mining support buy labour and
    services, not the materials the census measures, so a materials mix is not
    expected to track them. Coverage agrees - **6.7%** and **15.6%** against
    25-34% for extraction. This is the same exclusion agriculture makes, whose
    ten columns are all farms and no ``115``. **$53.0B stays on 2017.**

    ⚠️ **Utilities covers ``221100``/``S00101``/``S00202`` only.** ``221200`` gas
    distribution was tested on form 176 and rejected - the only index that wins
    is a 2014 form change in disguise - and ``221300`` water has no EIA source.
    **$29.4B stays open**, holding 2017.

    ⚠️ **``ore_seed`` is not applied separately** - ``531ORE`` is one of the 100
    columns ``services_transport_seed`` already moves, and applying both would
    index that column twice.

    ⚠️ **At 2017 every seed is the identity**, verified against the benchmark on
    each seed's own rows, so :func:`reproduction_check` still measures the column
    rescale alone.
    """
    # Deferred: inputs_structure imports this module, so a module-level import
    # here is a cycle. Same reason nowcast_va_taxes defers its analysis imports.
    from bedrock.analysis.nowcasting.agriculture_expense_seed import (  # noqa: PLC0415
        agriculture_seed,
    )
    from bedrock.analysis.nowcasting.inputs_structure import (  # noqa: PLC0415
        materials_seed,
        mining_seed,
        nonmaterial_seed,
    )
    from bedrock.analysis.nowcasting.services_transport_expense_seed import (  # noqa: PLC0415, E501
        services_transport_seed,
    )
    from bedrock.analysis.nowcasting.utilities_expense_seed import (  # noqa: PLC0415
        utilities_seed,
    )

    base = benchmark_intermediate()
    observed = pd.DataFrame(False, index=base.index, columns=base.columns)
    # Ordered: within manufacturing, non-materials is written after materials and
    # so wins on the 23 rows they share.
    #
    # ⚠️ **That now includes the three fuel rows, deliberately.** Since #997
    # added ``CSTFU``, ``nonmaterial_seed`` writes ``221200``, ``324110`` and
    # ``212100`` and overwrites whatever ``materials_seed`` put there from the
    # census mix. The survey bucket wins because it is annual and the census mix
    # is a two-point interpolation between 2017 and 2022 -- and because the
    # census material codes route manufacturers' gas to ``211000``, so they
    # carry no ``221200`` signal at all to lose (jvendries, review of #1000).
    overlays: list[tuple[str, pd.DataFrame]] = [
        ('manufacturing', materials_seed(year)),
        ('manufacturing', nonmaterial_seed(year)),
        ('services/transport', services_transport_seed(year)),
        ('agriculture', agriculture_seed(year)),
        ('utilities', utilities_seed(year)),
        ('mining', mining_seed(year)),
    ]

    claimed: dict[str, str] = {}
    for block, overlay in overlays:
        columns = [c for c in overlay.columns if c in base.columns]
        clash = sorted(c for c in columns if claimed.get(c, block) != block)
        if clash:
            raise ValueError(
                f'{block} and {claimed[clash[0]]} both seed {clash}, which would '
                f'index those columns twice. The blocks are meant to partition '
                f'the industries they reach.'
            )
        claimed.update({c: block for c in columns})
        rows = [r for r in overlay.index if r in base.index]
        # The seeds are in $M and the benchmark in USD. Only column shares are
        # read downstream so the units would cancel, but a frame carrying two
        # units is a trap for the next reader.
        # ⚠️ A seed rewrites a whole column, but most of those cells only moved
        # because the column was renormalised. Mark a cell observed when its
        # share *within the seeded rows* changed -- that is a cell-specific
        # index, which is what the price carry would duplicate.
        before = base.loc[rows, columns].astype(float)
        after = overlay.loc[rows, columns].astype(float) * MILLION_CURRENCY_TO_CURRENCY
        before_share = before.div(before.sum().replace(0.0, np.nan))
        after_share = after.div(after.sum().replace(0.0, np.nan))
        moved = (after_share - before_share).abs() > (1e-9 + 1e-6 * before_share.abs())
        base.loc[rows, columns] = after
        observed.loc[rows, columns] = moved.fillna(False)
    # No survey measures these cells; a column rescale moved them. See
    # BENCHMARK_SCRAP_PPI_BY_BUYER.
    unmeasured = [c for c in BENCHMARK_SCRAP_PPI_BY_BUYER if c in observed.columns]
    observed.loc[SCRAP_COMMODITY, unmeasured] = False
    return base, observed


def composed_seed(year: int) -> pd.DataFrame:
    """The composed seed alone; see :func:`composed_seed_and_observed`."""
    return composed_seed_and_observed(year)[0]


def observed_cells(year: int) -> pd.DataFrame:
    """Boolean ``commodity x industry``: cells a survey wrote, not the benchmark.

    Used to keep the price carry off cells a survey already answered. A seeded
    cell is ``Use2017[c, i] * survey(t) / survey(2017)`` -- a **nominal** value,
    so the price movement is already inside it. Multiplying by
    ``factor ** theta`` on top counts the same price twice, which at
    ``THETA_OFF_SURGE = 0.75`` is what happens to every seeded cell in 2018-2021.

    ⚠️ This is *where a survey spoke*, not *where the answer is good*. A cell a
    seed wrote from a recovered or held value is observed for this purpose,
    because the seed still supplied the nominal level the carry would duplicate.
    """
    return composed_seed_and_observed(year)[1]


@functools.cache
def scrap_ppi() -> pd.DataFrame:
    """The two scrap PPIs, ``year x series_id``; see :data:`SCRAP_PPI_CSV`."""
    table = pd.read_csv(SCRAP_PPI_CSV, dtype={'series_id': str})
    return table.pivot(index='year', columns='series_id', values='annual_average')


def _scrap_ppi_relative(buyers: dict[str, str], year: int, base: int) -> pd.Series:
    """``PPI(year) / PPI(base)`` for each buyer, on the series it is mapped to."""
    ppi = scrap_ppi()
    for needed in (year, base):
        if needed not in ppi.index:
            raise ValueError(
                f'no scrap PPI for {needed}; {SCRAP_PPI_CSV.name} covers '
                f'{int(ppi.index.min())}-{int(ppi.index.max())}'
            )
    now = ppi.loc[[year]].to_numpy(dtype=float)[0]
    then = ppi.loc[[base]].to_numpy(dtype=float)[0]
    relative = dict(zip(ppi.columns, now / then, strict=True))
    factor = pd.Series(buyers, name='series_id').map(relative).astype(float)
    factor.name = 'factor'
    factor.index.name = 'industry'
    return factor


def held_scrap_price_factor(year: int) -> pd.Series:
    """``PPI(year) / PPI(2022)`` for each buyer in :data:`SCRAP_PPI_BY_BUYER`.

    Exactly 1.0 up to :data:`LAST_MATERIALS_CENSUS`. Through that year the
    census interpolation already carries the nominal scrap level.
    """
    if year <= LAST_MATERIALS_CENSUS:
        return pd.Series(1.0, index=list(SCRAP_PPI_BY_BUYER), name='factor')
    return _scrap_ppi_relative(SCRAP_PPI_BY_BUYER, year, LAST_MATERIALS_CENSUS)


@functools.cache
def recovered_paper_consumption() -> pd.Series:
    """US apparent consumption of recovered paper by year, tonnes.

    Production + imports - exports, from :data:`RECOVERED_PAPER_CSV`.
    """
    table = pd.read_csv(RECOVERED_PAPER_CSV).set_index('year')
    consumed = table['production_t'] + table['import_t'] - table['export_t']
    consumed.name = 'recovered_paper_t'
    return consumed.astype(float)


def benchmark_scrap_value_factor(year: int) -> pd.Series:
    """``(Q(year) / Q(2017)) * (PPI(year) / PPI(2017))`` for each buyer in
    :data:`BENCHMARK_SCRAP_PPI_BY_BUYER`: the scrap bill in year dollars
    against 2017's, from measured quantity and price."""
    consumed = recovered_paper_consumption()
    if year not in consumed.index:
        raise ValueError(
            f'no recovered paper consumption for {year}; '
            f'{RECOVERED_PAPER_CSV.name} covers '
            f'{int(consumed.index.min())}-{int(consumed.index.max())}'
        )
    quantity = float(consumed[year] / consumed[SEED_YEAR])
    price = _scrap_ppi_relative(BENCHMARK_SCRAP_PPI_BY_BUYER, year, SEED_YEAR)
    return price * quantity


def _scale_scrap_cells(
    seed: pd.DataFrame, factor: pd.Series, columns: list[str]
) -> pd.DataFrame:
    """``seed[S00401, j] * factor[j]`` on *columns*; a copy, never in place."""
    if not columns:
        return seed
    out = seed.copy()
    for column in columns:
        held = float(np.asarray(out.at[SCRAP_COMMODITY, column]).item())
        out.at[SCRAP_COMMODITY, column] = held * float(factor[column])
    return out


def _carry_held_scrap(
    seed: pd.DataFrame, observed: pd.DataFrame, year: int
) -> pd.DataFrame:
    """Move the held metal-scrap cells on their PPI from 2022 (#768).

    ``seed[S00401, j] * (PPI(year) / PPI(2022)) ** theta`` on the observed
    cells of :data:`SCRAP_PPI_BY_BUYER`. Everything else is untouched.

    ⚠️ **This is not a second carry on an observed cell.** Past 2022 the census
    seed holds 2022 dollars, so no price movement from 2022 on is in the cell
    yet. This supplies that movement once, from the year the census stops, and
    the observed mask still keeps the BEA carry off the cell.

    ``theta`` is :func:`default_theta`, so the retired regime rule turns this
    into the identity in the years it sets theta to 0, as it should.
    """
    factor = held_scrap_price_factor(year) ** default_theta(year)
    columns = [
        c
        for c in factor.index
        if c in seed.columns and bool(observed.at[SCRAP_COMMODITY, c])
    ]
    return _scale_scrap_cells(seed, factor, columns)


def set_benchmark_scrap_shares(
    shares: pd.DataFrame, control: pd.Series, year: int
) -> pd.DataFrame:
    """Set each paper buyer's scrap share from measured quantity and price.

    The target is ``Use2017[S00401, j] * benchmark_scrap_value_factor(year)[j]
    / control[j]``: BEA's 2017 dollars moved on recovered-paper consumption and
    price, as a share of this year's intermediate total. The column's other
    cells are rescaled together so it still sums to one.

    Run on the carried shares and not on the seed, because the target needs
    the column total, and the seed holds every census column at its 2017 total.

    ⚠️ **The rest of the column absorbs the difference.** With the total fixed,
    a lower scrap bill raises every other input's share by the same factor. It
    is right only if the total is: see :data:`SCRAP_PPI_BY_BUYER`.

    The identity at 2017, where the benchmark already is the answer.
    """
    if year == SEED_YEAR:
        return shares
    bench = benchmark_intermediate()
    factor = benchmark_scrap_value_factor(year)
    out = shares.copy()
    for column in factor.index:
        if column not in out.columns:
            continue
        total = float(control[column])
        base = float(np.asarray(bench.at[SCRAP_COMMODITY, column]).item())
        if total <= 0 or base == 0:
            continue
        target = base * float(factor[column]) / total
        current = float(np.asarray(out.at[SCRAP_COMMODITY, column]).item())
        if not 0 <= target < 1 or current >= 1:
            raise ValueError(
                f'{column} {year}: scrap share {target:.4f} from quantity and '
                f'price cannot be placed in a column whose scrap share is '
                f'{current:.4f}'
            )
        out[column] = out[column] * ((1 - target) / (1 - current))
        out.at[SCRAP_COMMODITY, column] = target
    return out


def carried_column_shares(
    year: int, theta: float | pd.DataFrame | None = None, margins: bool = True
) -> pd.DataFrame:
    """:func:`carry_shares` on the 2017 benchmark and this year's deflator.

    ``theta`` defaults to :func:`default_theta` for the span, and ``margins``
    to the full purchaser deflator; ``theta=THETA_497, margins=False`` is #497
    as written.

    ⚠️ **The indispensable rows do not take the default.** With
    ``carry_indispensable_commodities_in_full`` on,
    :data:`INDISPENSABLE_COMMODITIES` are pinned at :data:`THETA_497` -- read
    that constant for why, and note the pin is applied *before* the observed
    mask, so a survey-answered energy cell is still held at 0 and not carried
    twice. Passing ``theta`` explicitly disables the pin: an explicit exponent
    is the caller's own experiment and is not second-guessed.

    ⚠️ **A ``commodity x industry`` theta is accepted here, not only a scalar**,
    because the mask has to compose with it and a caller cannot apply both.  An
    earlier version tested the exponent for truthiness and cast it with
    ``float()``, so passing the DataFrame that :func:`carry_shares` advertises
    raised *"The truth value of a DataFrame is ambiguous"* -- the hook was
    documented and unusable (jvendries, review of #1000).  Building the frame
    unconditionally costs one 402x402 allocation and makes theta ``0.0`` the
    same computation it always was: ``factor ** 0`` is 1.
    """
    given: float | pd.DataFrame = default_theta(year) if theta is None else theta
    seed, observed = composed_seed_and_observed(year)
    # Like the pin below, this belongs to the default rule: an explicit theta is
    # the caller's own experiment and is left alone.
    if theta is None and get_usa_config().carry_held_scrap_on_ppi:
        seed = _carry_held_scrap(seed, observed, year)
    if isinstance(given, pd.DataFrame):
        exponent = given.reindex(index=seed.index, columns=seed.columns).fillna(0.0)
    else:
        exponent = pd.DataFrame(float(given), index=seed.index, columns=seed.columns)
    # An explicit theta is the caller's own experiment and is left alone; the
    # pin belongs to the default rule it is replacing.
    if theta is None and get_usa_config().carry_indispensable_commodities_in_full:
        rows = [c for c in INDISPENSABLE_COMMODITIES if c in exponent.index]
        exponent.loc[rows, :] = THETA_497
    # ⚠️ A seeded cell is already nominal, so carrying it on price counts the
    # same movement twice. Hold the carry off wherever a survey spoke (#997).
    # This runs last: an observed indispensable cell is nominal from the survey
    # and must not be carried again, pin or no pin.
    exponent = exponent.mask(observed, 0.0)
    return carry_shares(seed, commodity_deflator(year, margins=margins), exponent)


def apply_column_control(shares: pd.DataFrame, control: pd.Series) -> pd.DataFrame:
    """Scale each column of a share matrix to its control total.

    ⚠️ **An all-zero column cannot absorb a control.** ``4200ID`` and ``814000``
    have no 2017 structure, so a control that puts real dollars on them has
    nowhere to spread them and is refused rather than silently dropped. The
    threshold is the workbook's own $1M grain.
    """
    control = control.reindex(shares.columns)
    if control.isna().any():
        missing = list(control.index[control.isna()])
        raise KeyError(f'column control is missing industries: {missing}')
    empty = shares.abs().sum(axis=0) == 0
    stranded = control[empty & (control.abs() > MILLION_CURRENCY_TO_CURRENCY)]
    if not stranded.empty:
        raise ValueError(
            'column control assigns intermediate dollars to industries with no '
            f'2017 structure to spread them over: {stranded.to_dict()}'
        )
    block = shares.mul(control, axis=1)
    block.index.name = 'commodity'
    block.columns.name = 'industry'
    return block


#: The buyer whose electricity moves on :data:`DATA_CENTER_ELECTRICITY_CSV`.
DATA_CENTER_BUYER = '518200'

#: US data center electricity use, TWh, 2017-2024. **Digitized** from Figure 1
#: of LBNL's *United States Data Center Energy Usage Report: 2025 Update*
#: (Smith et al., LBNL-2001758, June 2026, OSTI 3374245), which revises the
#: 2024 report's historical series. The report gives yearly values only in that
#: figure. The black historical line was traced against the chart's gridlines
#: (83.25 px per 100 TWh). Two checks against values the report states in text:
#: 2024 reads 190.4 against the stated 192 (0.8% low), and 2018 matches the
#: figure's "1.9% of U.S. Total" label. Only the ratio to 2017 is used, so a
#: uniform calibration error cancels.
DATA_CENTER_ELECTRICITY_CSV = (
    Path(__file__).resolve().parents[2]
    / 'extract'
    / 'external_data'
    / 'LBNL_data_center_electricity_USA.csv'
)


def data_center_electricity_index(year: int) -> float:
    """LBNL US data center electricity use relative to 2017."""
    table = pd.read_csv(DATA_CENTER_ELECTRICITY_CSV).set_index('year')['twh']
    if year not in table.index or SEED_YEAR not in table.index:
        raise KeyError(f'no LBNL data center electricity for {year}')
    return float(table[year] / table[SEED_YEAR])


def data_center_electricity_cell(year: int) -> float:
    """``221100`` x ``518200``, USD: the 2017 cell moved on LBNL kWh and EIA price.

    ``Use2017[221100, 518200] x (TWh / TWh_2017) x (p_commercial / p_2017)``.
    Assumes ``518200`` keeps its 2017 share of national data center
    electricity. Much hyperscale capacity sits in other industries, so this
    may overstate its growth, but it replaces a survey series that has the
    industry's kWh falling ~37% while the national total nearly triples (#1035).
    """
    from bedrock.transform.iot.eia_utility_go_adjustment import (  # noqa: PLC0415
        commercial_price_index,
    )

    _require_year(year)
    base = float(
        np.asarray(
            benchmark_intermediate().at[ELECTRICITY_COMMODITY, DATA_CENTER_BUYER]
        ).item()
    )
    price = commercial_price_index(year) / commercial_price_index(SEED_YEAR)
    return base * data_center_electricity_index(year) * price


def pinned_electricity_buyers(year: int) -> list[str]:
    """Buyers whose ``221100`` cell is written in Step 3 and held after it.

    The interior fit and GRAS keep these cells where
    :func:`pin_electricity_cells` writes them (``nowcast_interior_fit``,
    ``nowcast_mask.fixed_value_mask``). Today that is only
    :data:`DATA_CENTER_BUYER` under ``move_data_processing_electricity_on_lbnl``,
    where an independent physical series replaces the survey observation on
    this one cell (#1035). Empty with the flag off.
    """
    del year  # the held set does not vary by year yet
    if get_usa_config().move_data_processing_electricity_on_lbnl:
        return [DATA_CENTER_BUYER]
    return []


def pinned_gas_buyers() -> list[str]:
    """Buyers whose ``211000`` cell is written in Step 3 and held after it.

    The electric columns under ``hold_electric_gas_on_eia``; empty with it off.
    """
    if get_usa_config().hold_electric_gas_on_eia:
        return list(ELECTRIC_GAS_BUYERS)
    return []


#: Refinery industry whose co-product Supply cells GRAS must not invent (#1229).
REFINERY_INDUSTRY = '324110'
#: Co-product commodities held at seed-share × T17-at-seed column pin when
#: ``pin_refinery_secondaries_at_go_mix`` is on. ``424700`` is left free unless
#: smoke shows it must move with these.
REFINERY_SECONDARY_COMMODITIES = ('325110', '325190')


def pinned_refinery_secondaries() -> tuple[str, ...]:
    """Commodities whose ``324110`` Supply cell is held through GRAS (#1229).

    Empty with ``pin_refinery_secondaries_at_go_mix`` off. Assembly scales each
    held cell to its pre-scale seed share of the T17-at-seed ``324110`` column
    pin, then overlays Tier-1 on the returned list
    (:func:`~bedrock.transform.iot.nowcast_sut_assembly.apply_refinery_secondaries_go_mix_pin`).
    Own-product ``324110 × 324110`` stays free so column residuals land on the
    free cells of the column, mostly own-product.
    """
    if get_usa_config().pin_refinery_secondaries_at_go_mix:
        return REFINERY_SECONDARY_COMMODITIES
    return ()


def allocate_electric_gas(
    total: float,
    base_cells: pd.Series,
    room: pd.Series,
) -> pd.Series:
    """Split a held gas total across the electric columns, USD.

    Government columns take their 2017 share, up to *room*. ``221100`` takes the
    rest: the three merge into one Cornerstone industry, so the split between them
    doesn't reach ``A``, and EIA-923 cannot say which ownership column burned what.
    """
    shares = base_cells / float(base_cells.sum())
    cells = (shares * total).astype(float)
    government = [c for c in cells.index if c != ELECTRICITY_COMMODITY]
    cells[government] = cells[government].clip(upper=room[government].clip(lower=0.0))
    cells[ELECTRICITY_COMMODITY] = total - float(cells[government].sum())
    if float(cells[ELECTRICITY_COMMODITY]) > float(room[ELECTRICITY_COMMODITY]):
        raise ValueError(
            f'held gas of {total:,.0f} USD does not fit the electric columns: '
            f'{ELECTRICITY_COMMODITY} takes {float(cells[ELECTRICITY_COMMODITY]):,.0f} '
            f'with room for {float(room[ELECTRICITY_COMMODITY]):,.0f}'
        )
    return cells


def electric_gas_cells(year: int, control: pd.Series) -> pd.Series:
    """The electric columns' held ``211000`` cells in *year*, USD.

    BEA's 2017 total times EIA-923's gas bill relative to 2017, so BEA's level and
    EIA's movement. *control* is each column's intermediate total. *room* in a
    government column is that total less its other inputs at 2017 cells x input
    prices x kWh, the path the electricity accounting residual uses.
    """
    from bedrock.analysis.nowcasting.utilities_expense_seed import (  # noqa: PLC0415
        fuel_costs,
    )
    from bedrock.transform.iot.eia_utility_go_adjustment import (  # noqa: PLC0415
        retail_sales_mwh,
    )
    from bedrock.transform.iot.electricity_accounting_residual import (  # noqa: PLC0415
        input_price_relative,
    )

    _require_year(year)
    benchmark = benchmark_intermediate()
    buyers = list(ELECTRIC_GAS_BUYERS)
    base_cells = pd.Series(benchmark.loc[GAS_COMMODITY], dtype=float)[buyers]
    gas = fuel_costs()['gas']
    total = float(base_cells.sum()) * float(gas[year]) / float(gas[SEED_YEAR])
    if int(year) == SEED_YEAR:
        return base_cells
    other_2017 = benchmark[buyers].astype(float).sum(axis=0) - base_cells
    volume = retail_sales_mwh(year) / retail_sales_mwh(SEED_YEAR)
    floor = other_2017 * input_price_relative(year) * volume
    room = control.reindex(buyers).astype(float) - floor
    # The floor only keeps the smaller government columns from overflowing.
    # 221100 takes the rest, up to its whole intermediate total.
    room[ELECTRICITY_COMMODITY] = float(control[ELECTRICITY_COMMODITY])
    return allocate_electric_gas(total, base_cells, room)


def pin_electricity_cells(block: pd.DataFrame, year: int) -> pd.DataFrame:
    """Write the held cells (:func:`pinned_electricity_buyers`, :func:`pinned_gas_buyers`)."""
    buyers = [j for j in pinned_electricity_buyers(year) if j in block.columns]
    gas_buyers = pinned_gas_buyers()
    if not buyers and not gas_buyers:
        return block
    out = block.copy()
    if DATA_CENTER_BUYER in buyers and ELECTRICITY_COMMODITY in block.index:
        out.loc[ELECTRICITY_COMMODITY, DATA_CENTER_BUYER] = (
            data_center_electricity_cell(year)
        )
    if gas_buyers:
        cells = electric_gas_cells(year, block[gas_buyers].astype(float).sum(axis=0))
        for buyer in gas_buyers:
            out.loc[GAS_COMMODITY, buyer] = float(cells[buyer])
    return out


#: Primary batteries commodity whose carried Use dump cells Step 5 invents
#: when the row residual balloons (#1076).
PRIMARY_BATTERY_COMMODITY = '335912'
#: Buyers held when ``split_battery_family_on_aies`` is on: computers (the N
#: spike) and own-use (the other half of the industrial dump).
PRIMARY_BATTERY_BUYERS: tuple[str, ...] = ('334111', '335912')


#: Motorcycle / bicycle parts industry whose own-use Use cell balance dumps onto
#: when inventories and column identity collide (#1334).
MOTORCYCLE_INDUSTRY = '336991'
#: Pet-food commodity x veterinary-services industry cell held under
#: ``pin_vet_pet_food_cell`` (#1334).
VET_PET_FOOD_COMMODITY = '311111'
VET_INDUSTRY = '541940'


def _benchmark_cell_scaled_by_buyer_go(commodity: str, buyer: str, year: int) -> float:
    """2017 Use cell (USD) scaled by the buyer's gross-output path."""
    _require_year(year)
    base = float(np.asarray(benchmark_intermediate().at[commodity, buyer]).item())
    from bedrock.transform.iot.derived_intermediate_and_value_added import (  # noqa: PLC0415
        detail_gross_output_panel,
    )

    go = detail_gross_output_panel()
    base_go = float(np.asarray(go.at[buyer, SEED_YEAR]).item())
    year_go = float(np.asarray(go.at[buyer, int(year)]).item())
    if base_go <= 0.0:
        raise ValueError(
            f'{SEED_YEAR} gross output for buyer {buyer} is {base_go}; cannot '
            f'scale Use cell ({commodity}, {buyer}) by a non-positive base-year GO.'
        )
    return base * year_go / base_go


def _benchmark_intermediate_row_share(commodity: str, buyer: str) -> float:
    """Buyer's share of the commodity's 2017 intermediate-use row."""
    bench = benchmark_intermediate()
    cell = float(np.asarray(bench.at[commodity, buyer]).item())
    row = float(np.asarray(bench.loc[commodity]).sum())
    if row <= 0.0:
        raise ValueError(
            f'{SEED_YEAR} intermediate row for {commodity} sums to {row}; '
            f'cannot form a row share for buyer {buyer}.'
        )
    return cell / row


def pinned_primary_battery_buyers() -> list[str]:
    """Buyers whose ``335912`` cell is written in Step 3 and held after it.

    Empty with ``split_battery_family_on_aies`` off. Interior fit and GRAS
    keep the cells where :func:`pin_primary_battery_cells` writes them.
    """
    if get_usa_config().split_battery_family_on_aies:
        return list(PRIMARY_BATTERY_BUYERS)
    return []


def primary_battery_use_cell(year: int, buyer: str) -> float:
    """``335912`` x *buyer*, USD: 2017 cell scaled by the buyer's GO.

    Holds the 2017 Use coefficient against the buyer's output rather than
    letting interior fit / GRAS invent the cell from the thin carried seed.
    """
    return _benchmark_cell_scaled_by_buyer_go(PRIMARY_BATTERY_COMMODITY, buyer, year)


def pin_primary_battery_cells(block: pd.DataFrame, year: int) -> pd.DataFrame:
    """Write the held ``335912`` cells (:func:`pinned_primary_battery_buyers`)."""
    buyers = [j for j in pinned_primary_battery_buyers() if j in block.columns]
    if not buyers or PRIMARY_BATTERY_COMMODITY not in block.index:
        return block
    out = block.copy()
    for buyer in buyers:
        out.loc[PRIMARY_BATTERY_COMMODITY, buyer] = primary_battery_use_cell(
            year, buyer
        )
    return out


def pin_motorcycle_own_use_active() -> bool:
    """Whether ``336991 x 336991`` is written in Step 3 and held after it."""
    return bool(get_usa_config().pin_motorcycle_own_use)


def motorcycle_own_use_cell(year: int) -> float:
    """``336991 x 336991``, USD: 2017 cell scaled by motorcycle industry GO.

    Holds the published 2017 own-use coefficient against industry output so
    interior fit / GRAS cannot use the diagonal as the column residual sink
    (#1334). Keys off ``benchmark_intermediate``, not the balanced 2017 table.
    """
    return _benchmark_cell_scaled_by_buyer_go(
        MOTORCYCLE_INDUSTRY, MOTORCYCLE_INDUSTRY, year
    )


def pin_motorcycle_own_use_cell(block: pd.DataFrame, year: int) -> pd.DataFrame:
    """Write the held motorcycle own-use cell when the flag is on.

    Overwrites one cell after :func:`apply_column_control`, so the ``336991``
    column total leaves the control (same contract as
    :func:`pin_electricity_cells`). Free cells in the column are not rescaled.
    """
    if (
        not pin_motorcycle_own_use_active()
        or MOTORCYCLE_INDUSTRY not in block.index
        or MOTORCYCLE_INDUSTRY not in block.columns
    ):
        return block
    out = block.copy()
    out.loc[MOTORCYCLE_INDUSTRY, MOTORCYCLE_INDUSTRY] = motorcycle_own_use_cell(year)
    return out


def pin_vet_pet_food_active() -> bool:
    """Whether ``311111 x 541940`` is written in Step 3 and held after it."""
    return bool(get_usa_config().pin_vet_pet_food_cell)


def vet_pet_food_use_cell(year: int, *, row_target_usd: float | None = None) -> float:
    """``311111 x 541940``, USD: buyer-GO path capped to the row's 2017 share.

    Desired level is the 2017 cell scaled by veterinary-services GO. That path
    alone can exceed the pet-food intermediate row (``T016 − ΣY``) in later
    years, so the dollar write is ``min(go_scaled, share_2017 * row_target)``.
    A non-positive row target clamps to ``0``; with the hold mask that freezes
    the cell through balancing (2021-22 under ``v1.0.0_3a9300d``). Live v1.0
    leaves ``pin_vet_pet_food_cell`` off until the row-target root cause is
    fixed (#1336). ``row_target_usd`` defaults to
    :func:`~.nowcast_interior_fit.interior_row_targets` for ``311111``; tests
    pass it explicitly.
    """
    go_scaled = _benchmark_cell_scaled_by_buyer_go(
        VET_PET_FOOD_COMMODITY, VET_INDUSTRY, year
    )
    share = _benchmark_intermediate_row_share(VET_PET_FOOD_COMMODITY, VET_INDUSTRY)
    if row_target_usd is None:
        from bedrock.transform.iot.nowcast_interior_fit import (  # noqa: PLC0415
            interior_row_targets,
        )

        row_target_usd = float(
            interior_row_targets(int(year)).at[VET_PET_FOOD_COMMODITY]
        )
    return min(go_scaled, max(0.0, share * float(row_target_usd)))


def pin_vet_pet_food_cell(block: pd.DataFrame, year: int) -> pd.DataFrame:
    """Write the held vet pet-food cell when the flag is on.

    Overwrites one cell after :func:`apply_column_control`, so the ``541940``
    column total leaves the control (same contract as
    :func:`pin_electricity_cells`). Free cells in the column are not rescaled.
    """
    if (
        not pin_vet_pet_food_active()
        or VET_PET_FOOD_COMMODITY not in block.index
        or VET_INDUSTRY not in block.columns
    ):
        return block
    out = block.copy()
    out.loc[VET_PET_FOOD_COMMODITY, VET_INDUSTRY] = vet_pet_food_use_cell(year)
    return out


def derive_intermediate_use(
    year: int,
    theta: float | None = None,
    column_control: pd.Series | None = None,
    margins: bool = True,
) -> pd.DataFrame:
    """The Step 3 intermediate block, commodity x industry, USD, purchaser price.

    Passing ``column_control`` injects the column totals rather than reading
    :func:`intermediate_column_control`, which is what makes this runnable
    without the gross-output parquet -- a pipeline artefact that is not in the
    repository -- and what lets a better-sourced control be swapped in.

    At ``year = 2017`` the carry factors are all 1.0 and the only move left is
    the column rescale, which reproduces the published interior to BEA's own
    publication rounding -- see :func:`reproduction_check` for exactly how much
    that is and why it is not zero.

    Electricity / battery / motorcycle / vet Use pins are written only when
    ``theta is None`` (same gate as scrap / energy overlays: an explicit theta
    is the caller's own experiment). The interior-fit and GRAS hold masks still
    key off the config flags alone, so a theta experiment with a pin flag on
    freezes whatever dollars sit in those cells after Step 3 -- not the
    GO-scaled pin. Leave the flags off when passing an explicit theta.
    """
    _require_year(year)
    control = (
        intermediate_column_control(year) if column_control is None else column_control
    )
    shares = carried_column_shares(year, theta, margins=margins)
    # Like the scrap and energy steps in carried_column_shares, this belongs to
    # the default rule: an explicit theta is the caller's own experiment.
    if theta is None and get_usa_config().set_paper_scrap_from_recovered_paper:
        shares = set_benchmark_scrap_shares(shares, control, year)
    block = apply_column_control(shares, control)
    if theta is None:
        # Written only on the default theta path (see docstring). Hold masks
        # key off the flags alone (nowcast_interior_fit, nowcast_mask).
        block = pin_electricity_cells(block, year)
        block = pin_primary_battery_cells(block, year)
        block = pin_motorcycle_own_use_cell(block, year)
        block = pin_vet_pet_food_cell(block, year)
    from bedrock.transform.iot.nowcast_s00300_use import (  # noqa: PLC0415
        overlay_s00300_intermediate_block,
    )

    return overlay_s00300_intermediate_block(block, year)


def reproduction_check(theta: float | None = None) -> pd.Series:
    """How exactly the 2017 build reproduces the published 2017 interior.

    The plumbing test, not a test of the movement: at 2017 every carry factor is
    1.0, so anything left is the column rescale.

    ⚠️ **The residual is BEA's own rounding, and it does not vanish.** Published
    ``T005`` is one rounded number; the interior is 402 separately rounded cells
    summing to a different one. The gap is $350M on $14.9T economy-wide and at
    most $13M on any one column, but a *small* column wears it as a large
    fraction -- ``334610`` is $482M of intermediates and carries $6M of it, so
    the largest **relative** cell error is 1.05% while the largest **absolute**
    one is $6.0M, on a $19.2B cell. Both are reported, because either alone
    reads as the wrong kind of error.
    """
    built = derive_intermediate_use(SEED_YEAR, theta=theta)
    published = benchmark_intermediate()
    error = (built - published).abs()
    rescale = intermediate_column_control(SEED_YEAR) / published.sum(axis=0).replace(
        0, np.nan
    )
    relative = (error / published.abs().where(published.abs() > 0)).replace(
        [np.inf, -np.inf], np.nan
    )
    return pd.Series(
        {
            'max_column_rescale': float((rescale - 1).abs().max()),
            'max_absolute_cell_error_usd': float(error.to_numpy().max()),
            'max_relative_cell_error': float(relative.max().max()),
            'negative_cells': float((built.to_numpy() < 0).sum()),
        }
    )


__all__ = [
    'INTERMEDIATE_YEARS',
    'MARGIN_YEARS',
    'PRICE_SURGE',
    'SEED_YEAR',
    'SUMMARY_SUPPLY_VINTAGE',
    'SUPPLY_VALUATION_COLUMNS',
    'THETA_497',
    'THETA_ACROSS_SURGE',
    'INDISPENSABLE_COMMODITIES',
    'THETA_OFF_SURGE',
    'UNPRICED_COMMODITIES',
    'apply_column_control',
    'benchmark_intermediate',
    'data_center_electricity_cell',
    'data_center_electricity_index',
    'pin_electricity_cells',
    'pin_primary_battery_cells',
    'pin_motorcycle_own_use_active',
    'pin_motorcycle_own_use_cell',
    'pin_vet_pet_food_active',
    'pin_vet_pet_food_cell',
    'pinned_electricity_buyers',
    'pinned_gas_buyers',
    'pinned_primary_battery_buyers',
    'pinned_refinery_secondaries',
    'PRIMARY_BATTERY_BUYERS',
    'PRIMARY_BATTERY_COMMODITY',
    'primary_battery_use_cell',
    'MOTORCYCLE_INDUSTRY',
    'motorcycle_own_use_cell',
    'REFINERY_INDUSTRY',
    'REFINERY_SECONDARY_COMMODITIES',
    'VET_INDUSTRY',
    'VET_PET_FOOD_COMMODITY',
    'vet_pet_food_use_cell',
    'carried_column_shares',
    'carry_shares',
    'commodity_deflator',
    'commodity_price_factor',
    'default_theta',
    'derive_intermediate_use',
    'fitted_regime_theta',
    'detail_margin_rate',
    'intermediate_column_control',
    'margin_rate',
    'margin_rate_factor',
    'reproduction_check',
    'summary_margin_rate',
    'vapro',
]
