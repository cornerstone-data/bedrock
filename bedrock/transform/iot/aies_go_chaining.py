"""Chain manufacturing detail gross output on AIES receipts for 2023-24 (#1013).

⚠️ **What this fixes.** :func:`~bedrock.transform.iot.ec_go_adjustment.
apply_ec_adjustment` conditions manufacturing on the 2022 Economic Census and
then carries 2023 and 2024 forward on **BEA's own annual movement**.  That was
the only option when the module was written -- the Annual Survey of Manufactures
had been retired and its replacement was not yet published.  It is now, and BEA's
movement is measurably wrong.

Each industry measured against **its own 2017 ratio to Census receipts**, which
cancels the standing definitional wedge between census receipts and BEA gross
output:

=====  ===============  ================  ==================
year   median |drift|   industries >10%   sum |deviation|
=====  ===============  ================  ==================
2022             2.3%           4 of 138             $82bn
2023             6.1%          40 of 138            $271bn
2024             7.9%          59 of 138            $387bn
=====  ===============  ================  ==================

✅ **2022 is tight and 2023 breaks**, which is exactly where Census replaced the
Annual Survey of Manufactures with AIES and the first year off the Economic
Census benchmark.

⚠️ **It is a mix error, not a level error.** The aggregate ratio to census is
stable in every year (1.046 / 1.040 / 1.035 / 1.042), so $387bn of gross
misallocation nets to only -$35bn and nothing at the manufacturing total shows
it.  That is why this module preserves the manufacturing total and moves only the
distribution across industries.

Why census and not BEA
----------------------

Three industries have independent evidence, and all three favour census:

==========  ==========================  =========  =========
industry    what happened in 2024       census     BEA
==========  ==========================  =========  =========
``336411``  Boeing deliveries 528->348,     -8.8%     +8.2%
            door-plug crisis, 7-week
            machinists' strike
``331110``  hot-rolled coil ~$1,000 ->     -10.4%     -1.6%
            ~$700/ton, output flat
``324110``  crude runs +1.6%, crude         -7.5%    -11.0%
            cost -1.3%
==========  ==========================  =========  =========

⚠️ BEA has aircraft **growing 8.2%** in the worst year Boeing has had since the
MAX grounding.

⚠️ **The Boeing and steel figures are public record, not measurements from this
repository**, and are used only to say which *direction* is right where BEA and
census disagree on the sign.  The refineries case needs no outside knowledge and
is the strongest of the three.  Provenance for every number, marked source by
source, is in
``bedrock/analysis/nowcasting/About_1013_census_divergence_evidence.md``.  Refineries carries a fourth, physical check: on BEA's 2024 level
the implied margin over crude is $23.37/bbl against $31.02 in 2017 -- a 25%
compression in a year when margins had come off the 2022 spike but stayed
healthy.  On census's it is $34.14, slightly above 2017, which is what refiners
reported.

The invariant, and what it costs
--------------------------------

⚠️ **This module does NOT preserve BEA summary group totals**, and that is a
deliberate departure from :mod:`~bedrock.transform.iot.ec_go_adjustment`, whose
contract is that factors only move the within-group mix.  Measured: of the
$387bn of 2024 deviation, **$250bn is between summary groups** and only ~$137bn
within them.  Pooling to the BEA summary group leaves a 5.9% median drift with 3
of 17 groups over 10%, and pooling the whole aerospace family (``3364``) leaves
**+$37.4bn**, 1.048 -> 1.220 -- so the split-disagreement explanation does not
survive and a group-preserving conditioner would divide most of the correction
out, the same way holding the summary Supply row did in #1010.

✅ So the invariant is **the manufacturing total**, which census and BEA agree on
to within half a point in every year.  The cost is that conditioned summary
groups no longer reproduce BEA's published summary gross output for 2023-24.
That is the intended trade: BEA's published 2023-24 detail is the thing this
module says is wrong.

Run::

    uv run python -m bedrock.transform.iot.aies_go_chaining --check
    uv run python -m bedrock.transform.iot.aies_go_chaining --report
"""

from __future__ import annotations

import argparse
import functools

import numpy as np
import pandas as pd

from bedrock.extract.flowbyactivity import getFlowByActivity

#: The observation year the chain starts from: the most recent Economic Census,
#: where ``apply_ec_adjustment`` has already conditioned manufacturing and where
#: the ratio to census is tight (2.3% median drift).
ANCHOR_YEAR = 2022

#: The years AIES observes and BEA extrapolates.
CHAINED_YEARS = (2023, 2024)

#: Manufacturing only. AIES also covers trade and transport; whether the same
#: break is there is #1013 work item 2 and is deliberately not assumed here.
PREFIXES = ('31', '32', '33')

#: Industries outside manufacturing chained on their own census receipts when
#: ``chain_gas_distribution_on_aies`` is set, BEA industry -> NAICS code.
#: **Their level moves**: no total is held, so the summary group is released.
#:
#: ⚠️ **Gas distribution** (``221200``, NAICS ``221210``): census receipts fall
#: 9.5% from 2022 to 2023 and 14.5% to 2024 ($182.7bn, $165.3bn, $156.2bn), and
#: EIA natural gas sales fall 9% and 17%. BEA's output falls only 5% both years,
#: holding near its 2022 peak. From 2017 to 2022 BEA (1.79x) and the Economic
#: Census (1.82x) agree. Because business purchases of the commodity are output
#: less household purchases, BEA's level is what made them keep rising after
#: 2022 while EIA's fell (#1004).
UTILITY_CHAINS: dict[str, str] = {'221200': '221210'}

#: Census receipts flow names. The Economic Census and AIES spell the same
#: measure differently.
_EC_FLOW = 'RCPTOT'
_AIES_FLOW = 'RCPT_TOT_VAL'

#: The FBA source each year's receipts come from. Read through
#: :func:`getFlowByActivity`, never a parquet glob -- see :func:`_receipts_by_naics`.
_EC_SOURCE = 'Census_EC_Expenses'
_AIES_SOURCE = 'Census_AIES_Expenses'

#: Industries chained on their **combined** receipts, so each member moves by
#: the pool's growth and keeps its anchor-year share of it.
#:
#: ⚠️ **Cement and ready-mix concrete report receipts across the line.** From
#: 2022 to 2024, AIES has cement (``327310``) falling 9.6% while ready-mix
#: (``327320``) rises 19.5%. Cement's producer price index rose 18.9% over the
#: same years and USGS production value (tonnes x mill unit value) rose 7%, so
#: cement's own receipts cannot be right. The pair together grows 13.2%, which
#: fits both. The likely reading is that integrated cement-and-concrete
#: companies report more of their receipts under ready-mix in AIES than in the
#: 2022 Economic Census. Chained separately, cement's direct emission factor
#: comes out about 16% too high in 2024 (#1032).
POOLED_CHAINS: tuple[tuple[str, ...], ...] = (('327310', '327320'),)

#: Industries kept on BEA's own movement when ``hold_aies_outliers_on_bea`` is
#: set, because the census receipts disagree with every other measure.
#:
#: ⚠️ **Other basic organic chemicals** (``325190``): AIES has ``325199``
#: receipts rising 22% from 2022 to 2024 ($100bn to $122bn). Over the same
#: years the Federal Reserve production index for organic chemicals rises 0.4%,
#: the producer price index for ``325199`` falls 4%, QCEW employment falls 1%,
#: exports fall 20% ($40.0bn to $31.8bn), and AIES's own materials cost is flat
#: (-1%), so receipts less materials would rise 53%. Price times production puts
#: 2024 receipts near $96bn. BEA's own output rises 0.9%, which fits (#1211).
#:
#: ⚠️ **Electronic computers** (``334111``): AIES has ``334111`` receipts rising
#: 60% from 2023 to 2024 ($14.1bn to $22.6bn). Over the same years the Federal
#: Reserve production index for computer and peripheral equipment (``3341``)
#: rises 6.7%, the producer price index for ``334111`` rises 1%, BLS sectoral
#: output for parent ``33411`` is flat (+0.1%, $20.1bn), and BEA's own output
#: falls 14%. Census domestic exports of ``334111`` rise 80%, and AIES materials
#: track receipts (+61%), so the survey is internally consistent on costs and
#: trade agrees on direction -- but accepting the chain would put conditioned
#: GO near $43bn against ~$20bn independent dollar output for the whole
#: ``33411`` family. BEA's own movement is closer to the production / sectoral
#: path, though still below it. Hold until BEA brings AIES 2024 into its
#: annual update (#1076). The hold also covers ``CHAINED_YEARS`` 2023: AIES
#: receipts rise ~19% from 2022 to 2023 while BEA rises ~4%, Fed IP ~7%, BLS
#: sectoral ~9%, and domestic exports ~3% -- elevated, milder than 2024, and
#: accepted as the cost of one hold spanning both chained years.
BEA_HOLDS = frozenset({'325190', '334111'})

#: Bridged storage/primary battery family (#1076).
#:
#: ⚠️ **NAICS 2022 publishes only ``335910``**, so
#: :func:`~bedrock.transform.iot.ec_go_adjustment.ec_growth_factors` bridges the
#: family and keeps BEA's within-family relative movement. Primary batteries
#: (``335912``) then inherit the storage/EV boom: adjusted GO puts ~$12bn on
#: primary in 2024 while AIES already publishes the codes separately
#: (``335911`` ~$35.2bn, ``335912`` ~$3.7bn). The ordinary AIES chain cannot
#: correct the split -- ``receipts_on_common_basis`` needs six-digit receipts
#: in **both** the 2022 anchor and the chained year, and 2022 has only the
#: bridged parent -- so both members fall back to BEA movement and keep the
#: ~76/24 bridge shares.
#:
#: :func:`apply_battery_family_split` redistributes the family's GO total onto
#: AIES within-family receipt shares when ``split_battery_family_on_aies`` is
#: on. Family total unchanged; manufacturing and summary-group totals
#: unchanged.
#:
#: * **2024** -- both six-digits published; shares from that year's receipts
#:   (~90.5% storage / ~9.5% primary).
#: * **2023** -- AIES publishes ``335912`` only (``~$2,786M``) with no
#:   ``33591``/``3359`` parent for :func:`withheld_fill` to recover
#:   ``335911``. Primary GO is set to that receipt; storage takes the family
#:   remainder. Against the prior "borrow 2024 shares" path on the same
#:   family total (``~$42.8bn``), 9.5% would have put ``~$4.07bn`` on
#:   primary -- about ``$1.3bn`` / ~46% above the published receipt.
#: * **2022** -- EC publishes only bridged ``335910``, so both members take
#:   the 2024 within-family shares. Bound vs pinning primary at the AIES
#:   2023 receipt on the 2022 family total (``~$27.5bn``): 2024-share
#:   primary is ``~$2.62bn``, vs ``~$2.79bn`` absolute -- about ``$0.17bn`` /
#:   ~6% of the primary level.
BATTERY_FAMILY: tuple[str, ...] = ('335911', '335912')
#: Storage batteries (``335911``) and primary batteries (``335912``).
STORAGE_BATTERY_NAICS = BATTERY_FAMILY[0]
PRIMARY_BATTERY_NAICS = BATTERY_FAMILY[1]

#: Years the within-family split runs. Matches the EC-adjusted window -- that
#: is when the bridge forces BEA's within-family relative movement.
BATTERY_SPLIT_YEARS: tuple[int, ...] = (2022, 2023, 2024)


def _f(value: object) -> float:
    """One frame or series scalar as a float.

    ``.at`` and ``Series`` indexing are typed as a wide union that includes
    ``timedelta64``, so arithmetic on them does not typecheck.
    """
    return float(np.asarray(value).item())


def _source_and_flow(year: int) -> tuple[str, str]:
    """The FBA source and receipts flow name for one year."""
    if year <= ANCHOR_YEAR:
        return _EC_SOURCE, _EC_FLOW
    return _AIES_SOURCE, _AIES_FLOW


def _receipts_by_naics(year: int) -> pd.Series:
    """Six-digit NAICS -> total receipts, $M, for one year, as published."""
    levels = _receipts_all_levels(year)
    series = levels[
        (levels.index.str.len() == 6) & levels.index.str.startswith(PREFIXES)
    ]
    if series.empty:
        source, flow = _source_and_flow(year)
        raise ValueError(f'no six-digit manufacturing {flow!r} in {source} {year}')
    return series


@functools.cache
def _receipts_all_levels(year: int) -> pd.Series:
    """NAICS code at three to six digits -> total receipts, $M, for one year.

    Manufacturing plus the codes in :data:`UTILITY_CHAINS`. The parent levels
    are what :func:`withheld_fill` recovers withheld six-digit codes from.

    ⚠️ **Read through :func:`getFlowByActivity`, not a parquet glob.** An earlier
    version globbed ``extract/output_data`` directly and raised
    ``FileNotFoundError`` when the local cache was cold. That broke CI the moment
    this conditioner started shipping enabled, because CI has the Census API key
    but not the parquets: the glob bypassed both the **GCS fallback** and this
    directory's ``conftest`` guard, which turns a missing artifact into a skip
    that names it instead of an error that does not. Every other census reader in
    the repo already went through the loader -- see
    ``ec_manufacturing_output_check._rcptot``, whose docstring says so.

    The code sits on ``ActivityConsumedBy`` in both surveys, and the two spell
    the measure differently (:data:`_EC_FLOW` / :data:`_AIES_FLOW`).
    """
    # Local import: this module is imported from the GO panel that
    # ``ec_manufacturing_output_check`` itself reads, so a module-level import
    # would run the circle at import time.
    from bedrock.analysis.nowcasting.ec_manufacturing_output_check import (  # noqa: PLC0415, E501
        THOUSAND_TO_MILLION,
    )

    source, flow = _source_and_flow(year)
    frame = pd.DataFrame(
        getFlowByActivity(source, int(year), download_FBA_if_missing=True)
    )
    if 'ActivityConsumedBy' not in frame.columns:
        raise ValueError(f'{source} {year} carries no ActivityConsumedBy column')

    rows = frame[frame['FlowName'].astype(str) == flow]
    if rows.empty:
        raise ValueError(f'{flow!r} not found in {source} {year}')

    codes = rows['ActivityConsumedBy'].astype(str)
    keep = codes.str.fullmatch(r'\d{3,6}') & (
        codes.str.startswith(PREFIXES) | codes.isin(list(UTILITY_CHAINS.values()))
    )
    series = (
        pd.Series(
            rows['FlowAmount'].astype(float).to_numpy() * THOUSAND_TO_MILLION,
            index=codes.to_numpy(),
        )[keep.to_numpy()]
        .groupby(level=0)
        .sum()
    )
    if series.empty:
        raise ValueError(f'no manufacturing {flow!r} in {source} {year}')
    return series.sort_index()


def _fill_withheld() -> bool:
    from bedrock.utils.config.usa_config import get_usa_config  # noqa: PLC0415

    return get_usa_config().fill_withheld_aies_codes


def _held_on_bea() -> frozenset[str]:
    """:data:`BEA_HOLDS` when ``hold_aies_outliers_on_bea`` is set, else empty."""
    from bedrock.utils.config.usa_config import get_usa_config  # noqa: PLC0415

    return BEA_HOLDS if get_usa_config().hold_aies_outliers_on_bea else frozenset()


def _nearest_published(code: str, year: int) -> float:
    """*code*'s receipts in the nearest other year that publishes it, $M.

    Two years equally near give their geometric mean, so a 2023 gap takes the
    midpoint of 2022 and 2024. ``NaN`` if no other year publishes the code.
    """
    found = {
        other: float(_receipts_by_naics(other)[code])
        for other in (ANCHOR_YEAR, *CHAINED_YEARS)
        if other != year and code in _receipts_by_naics(other).index
    }
    found = {other: value for other, value in found.items() if value > 0.0}
    if not found:
        return float('nan')
    nearest = min(abs(other - year) for other in found)
    values = [value for other, value in found.items() if abs(other - year) == nearest]
    return float(np.exp(np.mean(np.log(values))))


@functools.cache
def withheld_fill(year: int) -> pd.DataFrame:
    """Six-digit codes AIES withholds in *year*, recovered from published parents.

    ⚠️ **AIES withholds a six-digit code in one year and publishes it in the
    other**, but still publishes its parent at five, four or three digits. The
    parent minus its published six-digit codes is then the withheld codes'
    total. In 2023, ``3251`` less its published codes leaves $162bn for
    ``325110`` and ``325199`` together, against $178bn in 2022 and $190bn in
    2024. Without this, ``325110`` falls back to BEA's movement and ``325190``
    chains on ethanol and ``325194`` alone (#1230).

    Only codes AIES publishes in its **other** year are filled. Codes in the
    Economic Census but in neither AIES year are a classification difference,
    not a withheld cell: AIES reports automobiles as ``336111``/``336112``
    (NAICS 2017) where the Economic Census has ``336110``. Several withheld
    siblings under one parent share the residual in proportion to
    :func:`_nearest_published`. A parent with nothing left over fills nothing.

    Columns: ``parent``, ``filled`` ($M), ``nearest`` ($M, the split weight).
    """
    columns = ['parent', 'filled', 'nearest']
    if year not in CHAINED_YEARS:
        return pd.DataFrame(columns=columns)
    levels = _receipts_all_levels(year)
    published = _receipts_by_naics(year)
    elsewhere: set[str] = set()
    for other in CHAINED_YEARS:
        if other != year:
            elsewhere |= set(_receipts_by_naics(other).index.astype(str))
    withheld = sorted(elsewhere - set(published.index.astype(str)))

    by_parent: dict[str, list[str]] = {}
    for code in withheld:
        parent = next((code[:n] for n in (5, 4, 3) if code[:n] in levels.index), None)
        if parent is not None:
            by_parent.setdefault(parent, []).append(code)

    rows = []
    for parent, codes in by_parent.items():
        children = [c for c in published.index.astype(str) if c.startswith(parent)]
        residual = float(levels[parent]) - float(published.reindex(children).sum())
        if residual <= RELEASE_DUST_USD_M:
            continue
        weights = pd.Series({c: _nearest_published(c, year) for c in codes}).dropna()
        weights = weights[weights > 0.0]
        if weights.empty:
            continue
        for naics, weight in weights.items():
            rows.append(
                {
                    'naics': str(naics),
                    'parent': parent,
                    'filled': residual * float(weight) / float(weights.sum()),
                    'nearest': float(weight),
                }
            )
    if not rows:
        return pd.DataFrame(columns=columns)
    return pd.DataFrame(rows).set_index('naics')[columns].sort_index()


def _chain_receipts(year: int, fill: bool) -> pd.Series:
    """Six-digit receipts for the chain, with withheld codes filled if *fill*."""
    published = _receipts_by_naics(year)
    if not fill:
        return published
    filled = withheld_fill(year)['filled'].astype(float)
    filled = filled[~filled.index.isin(published.index)]
    return pd.concat([published, filled]).sort_index()


def receipts_by_bea(year: int) -> pd.Series:
    """BEA detail industry -> census receipts, $M.

    Uses the same 2017-gross-output-share allocation the census conditioning
    already uses, so a NAICS code feeding several BEA industries is split the
    way BEA splits it rather than the way the census does.
    """
    return _receipts_by_bea(year, _fill_withheld())


@functools.cache
def _receipts_by_bea(year: int, fill: bool) -> pd.Series:
    from bedrock.analysis.nowcasting.ec_manufacturing_output_check import (  # noqa: PLC0415, E501
        _allocation,
    )

    receipts = _chain_receipts(year, fill)
    allocation = _allocation(PREFIXES)
    hit = allocation[allocation['naics'].isin(receipts.index)].copy()
    if hit.empty:
        raise ValueError(f'no NAICS in {year} census receipts maps to BEA detail')
    hit['value'] = hit['naics'].map(receipts).astype(float) * hit['share'].astype(float)
    return hit.groupby('bea')['value'].sum().sort_index()


@functools.cache
def _common_naics(year: int, fill: bool = False) -> frozenset[str]:
    """NAICS codes the census publishes in BOTH the anchor year and *year*.

    With *fill*, codes :func:`withheld_fill` recovers count as published.

    ⚠️ **Coverage is not stable across years** -- 909 six-digit codes in 2022,
    883 in 2023, 868 in 2024 -- so a ratio built from each year's full
    population divides two different universes.  It bites hardest on BEA's
    pooled ``A``-group industries, which draw on many NAICS codes: on the first
    build ``33399A`` came out at **+398%** and ``315000`` at **+197%**, which
    are mapping artefacts and not corrections.
    """
    # ``.index``, not the Series: ``frozenset(series)`` iterates the VALUES and
    # silently yields an empty intersection of floats.
    return frozenset(_receipts_by_naics(ANCHOR_YEAR).index.astype(str)) & frozenset(
        _chain_receipts(year, fill).index.astype(str)
    )


def receipts_on_common_basis(year: int, against: int) -> pd.Series:
    """Receipts by BEA industry, restricted to NAICS reporting in both years."""
    return _receipts_on_common_basis(year, against, _fill_withheld())


@functools.cache
def _receipts_on_common_basis(year: int, against: int, fill: bool) -> pd.Series:
    from bedrock.analysis.nowcasting.ec_manufacturing_output_check import (  # noqa: PLC0415, E501
        _allocation,
    )

    common = _common_naics(against if year == ANCHOR_YEAR else year, fill)
    receipts = _chain_receipts(year, fill)
    allocation = _allocation(PREFIXES)
    hit = allocation[allocation['naics'].isin(common)].copy()
    hit['value'] = hit['naics'].map(receipts).astype(float) * hit['share'].astype(float)
    return hit.dropna(subset=['value']).groupby('bea')['value'].sum().sort_index()


def chain_factors(year: int, members: list[str]) -> pd.Series:
    """Growth from :data:`ANCHOR_YEAR` to *year* on census receipts.

    Indexed by BEA detail industry over *members*.  ``NaN`` where the census
    does not observe the industry in **both** years -- the caller keeps BEA's
    own movement there rather than inventing one.

    ✅ **Both sides are built on the NAICS codes common to the two years**, so
    the ratio compares one population with itself.  See :func:`_common_naics`.

    Members of a :data:`POOLED_CHAINS` pool share the pool's growth.
    """
    base = receipts_on_common_basis(ANCHOR_YEAR, year)
    later = receipts_on_common_basis(year, year)
    shared = [
        m
        for m in members
        if m in base.index
        and m in later.index
        and float(base[m]) > 0.0
        and float(later[m]) > 0.0
    ]
    factors = pd.Series(np.nan, index=pd.Index(members, name='industry'), dtype=float)
    factors.loc[shared] = (
        later.reindex(shared).astype(float) / base.reindex(shared).astype(float)
    ).to_numpy()
    for pool in POOLED_CHAINS:
        # Only when census observes every member: a partial pool would chain
        # the observed members on a different population than the anchor.
        if all(code in shared for code in pool):
            factors.loc[list(pool)] = float(later.reindex(pool).sum()) / float(
                base.reindex(pool).sum()
            )
    return factors


def _battery_member_receipts(year: int) -> pd.Series | None:
    """Six-digit receipts for every :data:`BATTERY_FAMILY` member, or ``None``.

    Requires every member published and positive in *year*. Bridged parents
    (``335910``) do not count -- the point of the split is the observed
    within-family mix.
    """
    receipts = _receipts_by_naics(year)
    values: dict[str, float] = {}
    for code in BATTERY_FAMILY:
        if code not in receipts.index:
            return None
        value = float(receipts[code])
        if not np.isfinite(value) or value <= 0.0:
            return None
        values[code] = value
    return pd.Series(values, dtype=float)


def _battery_primary_only_receipts(year: int) -> float | None:
    """Published ``335912`` receipts when ``335911`` is missing, else ``None``.

    AIES 2023 publishes primary alone with no parent residual for storage, so
    the split pins primary GO to this receipt and gives storage the family
    remainder (:func:`apply_battery_family_split`).
    """
    if _battery_member_receipts(year) is not None:
        return None
    receipts = _receipts_by_naics(year)
    if PRIMARY_BATTERY_NAICS not in receipts.index:
        return None
    if STORAGE_BATTERY_NAICS in receipts.index:
        return None
    value = float(receipts[PRIMARY_BATTERY_NAICS])
    if not np.isfinite(value) or value <= 0.0:
        return None
    return value


@functools.cache
def battery_family_shares(year: int) -> pd.Series:
    """Within-family receipt shares for :data:`BATTERY_FAMILY` in *year*.

    Uses *year*'s published six-digit receipts when every member is present.
    Otherwise takes the nearest :data:`CHAINED_YEARS` observation that
    publishes both (ties -> geometric mean), matching the spirit of
    :func:`_nearest_published` when a parent residual is unavailable.

    Years that publish primary alone (AIES 2023) do not use this helper --
    :func:`apply_battery_family_split` pins primary to the receipt and gives
    storage the family remainder.
    """
    direct = _battery_member_receipts(year)
    if direct is not None:
        return direct / float(direct.sum())

    found: dict[int, pd.Series] = {}
    for other in CHAINED_YEARS:
        if other == year:
            continue
        got = _battery_member_receipts(other)
        if got is not None:
            found[other] = got
    if not found:
        raise ValueError(
            f'no AIES year publishes every member of {BATTERY_FAMILY}; '
            f'cannot split battery family GO for {year}'
        )
    nearest = min(abs(other - year) for other in found)
    values = [found[other] for other in found if abs(other - year) == nearest]
    if len(values) == 1:
        combined = values[0]
    else:
        combined = pd.Series(
            {
                code: float(np.exp(np.mean([np.log(float(v[code])) for v in values])))
                for code in BATTERY_FAMILY
            },
            dtype=float,
        )
    return combined / float(combined.sum())


def apply_battery_family_split(panel: pd.DataFrame) -> pd.DataFrame:
    """Redistribute :data:`BATTERY_FAMILY` GO onto AIES within-family shares.

    Keeps each year's family total; leaves every other industry and every year
    outside :data:`BATTERY_SPLIT_YEARS` unchanged. Returns a new frame.

    When AIES publishes primary (``335912``) but not storage (``335911``),
    primary GO is the published receipt and storage takes the remainder --
    not the nearest complete-year share mix.
    """
    members = [code for code in BATTERY_FAMILY if code in panel.index]
    if len(members) != len(BATTERY_FAMILY):
        missing = sorted(set(BATTERY_FAMILY) - set(members))
        raise KeyError(
            f'battery family split needs {BATTERY_FAMILY}; missing {missing}'
        )
    out = panel.copy()
    for year in BATTERY_SPLIT_YEARS:
        if year not in out.columns:
            continue
        total = float(out.loc[list(BATTERY_FAMILY), year].astype(float).sum())
        primary_only = _battery_primary_only_receipts(year)
        if primary_only is not None:
            if primary_only > total + RELEASE_DUST_USD_M:
                raise ValueError(
                    f'{year}: AIES primary-battery receipts ({primary_only:,.1f}) '
                    f'exceed the battery family GO total ({total:,.1f}); cannot '
                    f'assign the remainder to {STORAGE_BATTERY_NAICS}'
                )
            out.at[PRIMARY_BATTERY_NAICS, year] = primary_only
            out.at[STORAGE_BATTERY_NAICS, year] = total - primary_only
            continue
        shares = battery_family_shares(year).reindex(list(BATTERY_FAMILY))
        out.loc[list(BATTERY_FAMILY), year] = (shares * total).to_numpy()
    return out


def apply_aies_chaining(adjusted: pd.DataFrame, raw: pd.DataFrame) -> pd.DataFrame:
    """Rewrite manufacturing 2023-24 on census movement; hold the sector total.

    ``adjusted`` is the panel after
    :func:`~bedrock.transform.iot.ec_go_adjustment.apply_ec_adjustment`; ``raw``
    is the unadjusted panel, used only for the sector total to hold and for the
    fallback movement.  Returns a new frame; neither argument is mutated.

    Industries the census does not observe keep BEA's own movement off the
    anchor year, as do those in :data:`BEA_HOLDS` when the hold is on. The
    final rescale is over **all** manufacturing industries so that the observed
    and unobserved move onto one consistent total.
    """
    out = adjusted.copy()
    members = [code for code in out.index.astype(str) if str(code).startswith(PREFIXES)]
    if not members:
        return out
    if ANCHOR_YEAR not in out.columns:
        raise KeyError(f'the panel has no anchor year {ANCHOR_YEAR}')

    anchor = out.loc[members, ANCHOR_YEAR].astype(float)
    raw_anchor = raw.loc[members, ANCHOR_YEAR].astype(float)
    held = [code for code in members if code in _held_on_bea()]

    for year in CHAINED_YEARS:
        if year not in out.columns:
            continue
        census = chain_factors(year, members)
        census.loc[held] = np.nan
        bea = (
            raw.loc[members, year].astype(float) / raw_anchor.replace(0.0, np.nan)
        ).fillna(1.0)
        growth = census.fillna(bea)
        implied = anchor * growth
        target = float(raw.loc[members, year].astype(float).sum())
        total = float(implied.sum())
        if not np.isfinite(total) or total <= 0.0:
            raise ValueError(f'{year} implied manufacturing total is {total}')
        out.loc[members, year] = (implied * (target / total)).to_numpy()
    return out


def utility_chain_factors(year: int) -> pd.Series:
    """Census growth from :data:`ANCHOR_YEAR` to *year* for each of :data:`UTILITY_CHAINS`.

    ``NaN`` where the census does not publish the code in both years, and the
    caller then keeps BEA's own level.
    """
    base, later = _receipts_all_levels(ANCHOR_YEAR), _receipts_all_levels(year)
    out = {}
    for industry, naics in UTILITY_CHAINS.items():
        b, y = base.get(naics, np.nan), later.get(naics, np.nan)
        out[industry] = float(y) / float(b) if b > 0.0 and y > 0.0 else np.nan
    return pd.Series(out, dtype=float)


def apply_utility_chaining(panel: pd.DataFrame) -> pd.DataFrame:
    """:data:`UTILITY_CHAINS` industries in 2023-24 on their census growth.

    Each takes its own :data:`ANCHOR_YEAR` level times census growth. ⚠️ **No
    total is held**, unlike :func:`apply_aies_chaining`: the level is what
    disagrees with census and EIA, so holding a group would hand the correction
    to a sibling (water, for gas distribution) on nothing observed. The summary
    group is released instead (:func:`released_groups`), as
    :func:`~bedrock.transform.iot.eia_utility_go_adjustment.apply_eia_utility_adjustment`
    does for electricity. Returns a new frame; every other row and year is
    returned unchanged.
    """
    out = panel.copy()
    if ANCHOR_YEAR not in out.columns:
        raise KeyError(f'the panel has no anchor year {ANCHOR_YEAR}')
    for year in CHAINED_YEARS:
        if year not in out.columns:
            continue
        factors = utility_chain_factors(year)
        for industry in UTILITY_CHAINS:
            factor = float(factors[industry])
            if industry in out.index and np.isfinite(factor):
                out.at[industry, year] = _f(out.at[industry, ANCHOR_YEAR]) * factor
    return out


#: A group total this conditioner does not move is free to stay held, so the
#: release is not blanket. In $M; the panel's own dust scale.
RELEASE_DUST_USD_M = 1.0


def released_groups() -> frozenset[str]:
    """Summary groups whose published Supply row must give way, or empty.

    With ``chain_gas_distribution_on_aies`` set, this always includes the group
    of each :data:`UTILITY_CHAINS` industry, because that chain moves the level.

    ⚠️ **Why a release is needed at all.**
    :func:`~bedrock.transform.iot.nowcast_supply_go_control.fit_block`
    renormalises the gross-output target to each summary group's own block
    total, so a change that moves mass *between* groups is divided out.
    Measured on 2024 with this conditioner on: manufacturing gross output moves
    **$792.1bn** in absolute terms but only **$624.5bn** reaches the commodity
    rows, and the shortfall is not spread evenly -- pass-through tracks
    inversely with an industry's share of its own group.

    ==========  =========================  ==============
    industry    share of its summary group  pass-through
    ==========  =========================  ==============
    ``324110``                      91.1%            0.07
    ``331110``                      41.6%            0.57
    ``336411``                      35.4%            0.70
    ``321100``                      30.2%            1.04
    ==========  =========================  ==============

    ⚠️ **Petroleum refineries gets 7% of its correction.** At 91.1% of group
    ``324`` it can only move against siblings worth 8.9%, so the cap is
    structural -- and it lands on the industry that motivated #1013 and matters
    most for the release year.

    ✅ **The release is not a trade-off; it is required by the framework.**
    Industry output and commodity output are two margins of one supply-use
    table.  Moving an industry's output while pinning the published summary
    commodity row asserts two incompatible totals, and the fit resolves the
    contradiction by handing the difference to the group's other industries --
    which is what the 0.07 above *is*.  There is no version of this where the
    industry side moves and the commodity side does not.

    ✅ **What is optional is only the scope.** The release covers exactly the
    groups this conditioner moves: a group whose total is unchanged has no
    contradiction to resolve, so its published cell is kept.  That is measured
    per group rather than applied blanket to manufacturing.
    """
    from bedrock.transform.iot.derived_intermediate_and_value_added import (  # noqa: PLC0415, E501
        detail_gross_output_panel,
    )
    from bedrock.transform.iot.ec_go_adjustment import (  # noqa: PLC0415
        _industry_parent,
        apply_ec_adjustment,
    )
    from bedrock.utils.config.usa_config import get_usa_config  # noqa: PLC0415

    config = get_usa_config()
    released: set[str] = set()
    if config.chain_gas_distribution_on_aies:
        # The chain moves the level, so the group always moves with it.
        released.update(
            _industry_parent()[code]
            for code in UTILITY_CHAINS
            if code in _industry_parent()
        )
    if not config.chain_manufacturing_on_aies:
        return frozenset(released)

    raw = detail_gross_output_panel(ec_adjusted=False)
    held = apply_ec_adjustment(raw)
    moved = apply_aies_chaining(held, raw)
    parents = _industry_parent()
    members = [
        code
        for code in raw.index.astype(str)
        if str(code).startswith(PREFIXES) and str(code) in parents
    ]
    groups = pd.Series([parents[m] for m in members], index=members)

    for year in CHAINED_YEARS:
        if year not in raw.columns:
            continue
        delta = moved.loc[members, year].astype(float) - held.loc[members, year].astype(
            float
        )
        by_group = delta.groupby(groups).sum().abs()
        released.update(by_group[by_group > RELEASE_DUST_USD_M].index.astype(str))
    return frozenset(released)


def report() -> pd.DataFrame:
    """Per chained year: how far BEA and the chained panel sit from census."""
    from bedrock.transform.iot.derived_intermediate_and_value_added import (  # noqa: PLC0415, E501
        detail_gross_output_panel,
    )
    from bedrock.transform.iot.ec_go_adjustment import (  # noqa: PLC0415, E501
        apply_ec_adjustment,
    )

    raw = detail_gross_output_panel(ec_adjusted=False)
    # Built here rather than read off the config: the flag is off by default and
    # the point of the report is to show what turning it on would do.
    adjusted = apply_ec_adjustment(raw)
    chained = apply_aies_chaining(adjusted, raw)
    rows = []
    for year in (ANCHOR_YEAR, *CHAINED_YEARS):
        census = receipts_by_bea(year)
        base = receipts_by_bea(ANCHOR_YEAR)
        shared = [
            c
            for c in census.index
            if c in raw.index and c in base.index and float(base[c]) > 0
        ]
        anchor_ratio = adjusted.loc[shared, ANCHOR_YEAR].astype(float) / base.reindex(
            shared
        ).astype(float)
        expected = census.reindex(shared).astype(float) * anchor_ratio
        for label, panel in (
            ('bea', raw),
            ('ec_adjusted', adjusted),
            ('chained', chained),
        ):
            value = panel.loc[shared, year].astype(float)
            rows.append(
                {
                    'year': year,
                    'basis': label,
                    'industries': len(shared),
                    'sum_abs_dev_bn': float((value - expected).abs().sum()) / 1e3,
                    'net_dev_bn': float((value - expected).sum()) / 1e3,
                    'ratio_to_census': float(value.sum())
                    / float(census.reindex(shared).sum()),
                }
            )
    return pd.DataFrame(rows)


def filled_report() -> pd.DataFrame:
    """Each filled code, its parent, and the growth it gives its BEA industry.

    ``growth_published`` is the chain factor on published codes only and
    ``growth_filled`` the factor with the fill, so the effect of the flag reads
    off one row. Built here regardless of the flag.
    """
    from bedrock.analysis.nowcasting.ec_manufacturing_output_check import (  # noqa: PLC0415, E501
        _allocation,
    )

    allocation = _allocation(PREFIXES)
    frames = []
    for year in CHAINED_YEARS:
        fill = withheld_fill(year)
        if fill.empty:
            continue
        frame = fill.reset_index().assign(year=year)
        frame['bea'] = frame['naics'].map(
            allocation.groupby('naics')['bea'].agg(lambda s: ','.join(sorted(set(s))))
        )
        for label, flag in (('growth_published', False), ('growth_filled', True)):
            base = _receipts_on_common_basis(ANCHOR_YEAR, year, flag)
            later = _receipts_on_common_basis(year, year, flag)
            growth = (later / base.replace(0.0, np.nan)).astype(float)
            frame[label] = frame['bea'].map(
                lambda codes: growth.get(str(codes).split(',')[0], np.nan)
            )
        frames.append(frame)
    if not frames:
        return pd.DataFrame()
    out = pd.concat(frames, ignore_index=True)
    out[['filled', 'nearest']] = out[['filled', 'nearest']] / 1e3
    return out.rename(columns={'filled': 'filled_bn', 'nearest': 'nearest_bn'})[
        [
            'year',
            'naics',
            'parent',
            'filled_bn',
            'nearest_bn',
            'bea',
            'growth_published',
            'growth_filled',
        ]
    ]


def _check_fill() -> list[str]:
    """A fill never takes a parent past its published total, and is positive."""
    failures = []
    for year in CHAINED_YEARS:
        fill = withheld_fill(year)
        if fill.empty:
            continue
        levels = _receipts_all_levels(year)
        published = _receipts_by_naics(year)
        if (fill['filled'].astype(float) <= 0.0).any():
            failures.append(f'{year} filled a code with a non-positive value')
        for parent, rows in fill.groupby('parent'):
            children = [c for c in published.index.astype(str) if c.startswith(parent)]
            total = float(published.reindex(children).sum()) + float(
                rows['filled'].sum()
            )
            if abs(total - float(levels[parent])) > RELEASE_DUST_USD_M:
                failures.append(
                    f'{year} {parent}: published children plus fill {total:,.1f} '
                    f'!= parent {float(levels[parent]):,.1f}'
                )
    return failures


def check() -> int:
    """Assert the invariants the module claims. Returns an exit code."""
    from bedrock.transform.iot.derived_intermediate_and_value_added import (  # noqa: PLC0415, E501
        detail_gross_output_panel,
    )
    from bedrock.transform.iot.ec_go_adjustment import (  # noqa: PLC0415
        apply_ec_adjustment,
    )

    raw = detail_gross_output_panel(ec_adjusted=False)
    base = apply_ec_adjustment(raw)
    chained = apply_aies_chaining(base, raw)
    members = [c for c in raw.index.astype(str) if str(c).startswith(PREFIXES)]
    others = [c for c in raw.index.astype(str) if not str(c).startswith(PREFIXES)]
    failures: list[str] = []

    for column in raw.columns:
        if column in CHAINED_YEARS:
            continue
        if not np.allclose(
            chained[column].astype(float), base[column].astype(float), equal_nan=True
        ):
            failures.append(f'{column} moved but is not a chained year')

    for year in CHAINED_YEARS:
        if year not in raw.columns:
            continue
        got = float(chained.loc[members, year].astype(float).sum())
        want = float(raw.loc[members, year].astype(float).sum())
        if abs(got - want) > max(1.0, 1e-9 * abs(want)):
            failures.append(f'{year} manufacturing total {got:,.1f} != {want:,.1f}')
        moved = ~np.isclose(
            chained.loc[others, year].astype(float),
            base.loc[others, year].astype(float),
        )
        if moved.any():
            failures.append(f'{year} moved {int(moved.sum())} non-manufacturing rows')
        if (chained.loc[members, year].astype(float) < 0).any():
            failures.append(f'{year} produced a negative manufacturing gross output')

    frame = report()
    for year in CHAINED_YEARS:
        rows = frame[frame['year'] == year]
        if rows.empty:
            continue
        bea = float(rows[rows['basis'] == 'bea']['sum_abs_dev_bn'].iloc[0])
        if not bea > 0:
            failures.append(f'{year} has no measured BEA deviation to fix')

    failures.extend(_check_fill())

    for line in failures:
        print(f'FAIL {line}')
    if failures:
        return 1
    print(
        f'ok: {len(members)} manufacturing industries, chained {CHAINED_YEARS}, '
        f'sector total held, {len(others)} other rows untouched'
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true', help='assert the invariants')
    parser.add_argument('--report', action='store_true', help='deviation from census')
    args = parser.parse_args()
    if args.report:
        pd.set_option('display.width', 200)
        print(report().round(3).to_string(index=False))
        print('\nWithheld codes filled from their published parent (#1230):')
        print(filled_report().round(3).to_string(index=False))
    if args.check or not args.report:
        return check()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
