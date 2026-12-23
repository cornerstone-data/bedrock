"""Tests for the GHGRP sector floor and ceiling (#1060)."""

from __future__ import annotations

import pandas as pd
import pytest

import bedrock.transform.ghg.ghgrp_sector_floor as gf
from bedrock.extract.stewifbs.facility_combustion import (
    recode_naics_to_2017,
    sticky_photo_merge_naics,
)

COAL = 'UMD_GHGIA_T_3_11.coal'
NG_MFG = 'UMD_GHGIA_T_3_11.ng_manufacturing'
NG_NON = 'UMD_GHGIA_T_3_11.natural_gas_nonmanufacturing'
STILL_GAS = 'UMD_GHGIA_T_3_11.petroleum_still_gas'


def test_match_to_sectors_uses_the_longest_prefix() -> None:
    by_naics = pd.Series({'324110': 5.0, '327310': 3.0, '331111': 2.0, '999999': 1.0})
    sectors = pd.Index(['32411', '3241', '327310', '3311'])
    out = gf.match_to_sectors(by_naics, sectors)
    assert out['32411'] == 5.0  # not the shorter 3241
    assert out['327310'] == 3.0
    assert out['3311'] == 2.0
    assert '999999' not in out.index


def test_recode_before_match_hits_2017_detail_sectors() -> None:
    """Other-vintage NAICS must hit 2017 detail FBS codes after recode (#1068).

    Without recode, ``333315`` (2007 photo) and ``212115`` (2022 underground coal)
    miss their 2017 detail sectors under longest-prefix match.
    """
    reported = pd.Series({'333315': 35.0e6, '212115': 1.0e6})
    sectors = pd.Index(['333316', '212112', '33331', '2121'])
    before = gf.match_to_sectors(reported, sectors)
    assert '333316' not in before.index
    assert '212112' not in before.index

    recoded_index = recode_naics_to_2017(pd.Series(reported.index, dtype=str))
    by_2017 = reported.groupby(recoded_index.to_numpy()).sum()
    after = gf.match_to_sectors(by_2017, sectors)
    assert after['333316'] == pytest.approx(35.0e6)
    assert after['212112'] == pytest.approx(1.0e6)


def test_sticky_333310_then_match_contributes_to_333316() -> None:
    """Plant sticky: prior 333316 + report 333310 lands on 333316 (#1309)."""
    naics = sticky_photo_merge_naics(
        pd.Series(['xerox']),
        pd.Series(['333310']),
        {'xerox': '333316'},
    )
    by_naics = pd.Series([29.0e6], index=naics.to_numpy())
    matched = gf.match_to_sectors(by_naics, pd.Index(['333314', '333316', '333318']))
    assert matched['333316'] == pytest.approx(29.0e6)
    assert '333314' not in matched.index
    assert '333318' not in matched.index


def test_fuel_mix_falls_back_to_parent_then_pool() -> None:
    pool = pd.DataFrame(
        {'Coal': [3.0, 0.0, 0.0], 'Natural Gas': [1.0, 0.0, 6.0]},
        index=['327310', '327400', '311221'],
    )
    assert gf.fuel_mix(pool, '327310').to_dict() == {'Coal': 0.75, 'Natural Gas': 0.25}
    # 327400 has no combustion of its own: NAICS-4 parent 3273 is all 327310's mix
    assert gf.fuel_mix(pool, '327999')['Coal'] == pytest.approx(0.75)
    assert gf.fuel_mix(pool, '336111')['Natural Gas'] == pytest.approx(0.7)


def test_floor_moves_match_the_recipients_fuel_and_respect_donor_floors() -> None:
    have = pd.Series({'327310': 40.0, '311221': 100.0, '325110': 50.0})
    floor = pd.Series({'327310': 64.0, '311221': 20.0, '325110': 48.0})
    pool = pd.DataFrame(
        {
            'Coal': [6.0, 30.0, 0.0],
            'Natural Gas': [2.0, 50.0, 30.0],
            'Petroleum': [0.0, 0.0, 0.0],
        },
        index=['327310', '311221', '325110'],
    )
    add, give, _ = gf.floor_moves(have, floor, pool)
    # cement short 24, in its own 75/25 coal/gas mix
    assert add.loc['327310', 'Coal'] == pytest.approx(18.0)
    assert add.loc['327310', 'Natural Gas'] == pytest.approx(6.0)
    # each fuel taken only from that fuel
    assert give['Coal'].sum() == pytest.approx(18.0)
    assert give['Natural Gas'].sum() == pytest.approx(6.0)
    # 325110 has 2 of slack: its gas capacity is 2, so it gives at most 2
    assert give.loc['325110'].sum() <= 2.0 + 1e-12


def test_floor_moves_spill_a_short_fuel_to_fuels_with_spare_capacity() -> None:
    # 'a' burns only coal, but no donor has coal to give: its need moves to gas.
    have = pd.Series({'a': 0.0, 'b': 100.0})
    floor = pd.Series({'a': 50.0, 'b': 0.0})
    pool = pd.DataFrame(
        {'Coal': [1.0, 0.0], 'Natural Gas': [0.0, 100.0]}, index=['a', 'b']
    )
    add, give, _ = gf.floor_moves(have, floor, pool)
    assert add.loc['a', 'Coal'] == pytest.approx(0.0)
    assert add.loc['a', 'Natural Gas'] == pytest.approx(50.0)
    assert give.loc['b', 'Natural Gas'] == pytest.approx(50.0)


def test_floor_moves_raise_when_all_fuels_cannot_cover() -> None:
    have = pd.Series({'a': 0.0, 'b': 10.0})
    floor = pd.Series({'a': 50.0, 'b': 0.0})
    pool = pd.DataFrame(
        {'Coal': [1.0, 0.0], 'Natural Gas': [0.0, 10.0]}, index=['a', 'b']
    )
    with pytest.raises(ValueError, match='across all fuels'):
        gf.floor_moves(have, floor, pool)


def test_only_eligible_sectors_donate() -> None:
    have = pd.Series({'a': 0.0, 'good': 100.0, 'poor': 100.0})
    floor = pd.Series({'a': 30.0})
    pool = pd.DataFrame(
        {'Natural Gas': [1.0, 100.0, 100.0]}, index=['a', 'good', 'poor']
    )
    add, give, _ = gf.floor_moves(have, floor, pool, eligible=pd.Index(['good']))
    assert give.index.tolist() == ['good']
    assert give.loc['good', 'Natural Gas'] == pytest.approx(30.0)


def _row(
    sector: str,
    meta: str,
    amount: float,
    flowable: str = gf.CO2,
    sector_source_name: str = 'NAICS_2017_Code',
) -> dict[str, object]:
    return {
        'Flowable': flowable,
        'SectorProducedBy': sector,
        'SectorSourceName': sector_source_name,
        'MetaSources': meta,
        'AttributionSources': 'Hybrid_Facility_MECS',
        'FlowAmount': amount,
    }


def test_apply_floor_conserves_each_activity_set_and_spares_still_gas(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fbs = pd.DataFrame(
        [
            _row('327310', 'UMD_GHGIA_T_2_S1.direct', 40.0),  # process
            _row('327310', COAL, 3.0),
            _row('327310', NG_MFG, 1.0),
            _row('311221', COAL, 30.0),
            _row('311221', NG_MFG, 40.0),
            _row('325110', NG_NON, 30.0),
            _row('32411', STILL_GAS, 90.0),
            _row('325110', NG_MFG, 5.0, flowable='Methane'),
        ]
    )
    monkeypatch.setattr(
        gf,
        'ghgrp_co2e_by_naics',
        lambda year, gases=None: pd.Series(
            {'327310': 64.0, '311221': 10.0, '325110': 5.0, '324110': 90.0}
        ),
    )
    # every sector a donor-eligible 0.9: none capped, none low-coverage
    monkeypatch.setattr(
        gf, 'median_coverage', lambda codes: pd.Series(0.9, index=codes)
    )
    out = gf.apply_ghgrp_sector_floor(fbs, gf.SPILL_ANCHOR_YEAR)
    co2 = out[out['Flowable'] == gf.CO2]
    by_sector = co2.groupby('SectorProducedBy')['FlowAmount'].sum()
    assert by_sector['327310'] == pytest.approx(64.0)
    before = fbs[fbs['Flowable'] == gf.CO2].groupby('MetaSources')['FlowAmount'].sum()
    after = co2.groupby('MetaSources')['FlowAmount'].sum()
    pd.testing.assert_series_equal(before, after)
    added = out[out['AttributionSources'] == gf.FLOOR_ATTRIBUTION]
    by_fuel = added.groupby('MetaSources')['FlowAmount'].sum()
    assert by_fuel.sum() == pytest.approx(20.0)
    assert by_fuel[COAL] == pytest.approx(15.0)  # cement's own 3:1 coal:gas mix
    # still gas is not a donor
    still = out[out['MetaSources'] == STILL_GAS]
    assert still['FlowAmount'].tolist() == [90.0]
    assert out.loc[out['Flowable'] == 'Methane', 'FlowAmount'].tolist() == [5.0]


def test_floor_moves_use_released_co2_before_donors() -> None:
    have = pd.Series({'a': 0.0, 'b': 100.0})
    floor = pd.Series({'a': 30.0})
    pool = pd.DataFrame({'Natural Gas': [1.0, 100.0]}, index=['a', 'b'])
    first = pd.Series({'Natural Gas': 20.0})
    add, give, used = gf.floor_moves(have, floor, pool, first=first)
    assert used['Natural Gas'] == pytest.approx(20.0)
    assert give.loc['b', 'Natural Gas'] == pytest.approx(10.0)


def test_apply_ceiling_trims_fully_covered_sectors_and_gives_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Refinery 10 over its GHGRP CO2: 5 fills cement's deficit, 5 goes to the
    low-coverage sector; still gas and each activity set's total are unchanged."""
    fbs = pd.DataFrame(
        [
            _row('32411', NG_MFG, 120.0),
            _row('32411', STILL_GAS, 90.0),
            _row('32411', 'UMD_GHGIA_T_3_11.petroleum_use', 7.0)
            | {
                'AttributionSources': 'Nowcast_Detail_Use_AfterRedef'
            },  # on-site vehicles: not comparable
            _row('327310', NG_MFG, 45.0),
            _row('311', NG_MFG, 20.0),
        ]
    )
    ghgrp = pd.Series({'324110': 200.0, '327310': 50.0})
    monkeypatch.setattr(gf, 'ghgrp_co2e_by_naics', lambda year, gases=None: ghgrp)
    cov = {'32411': 1.0, '327310': 0.9, '311': 0.5}
    monkeypatch.setattr(
        gf,
        'median_coverage',
        lambda codes: pd.Series([cov[c] for c in codes], index=codes),
    )
    out = gf.apply_ghgrp_sector_floor(fbs, gf.SPILL_ANCHOR_YEAR)
    by = out.groupby(['SectorProducedBy', 'MetaSources'])['FlowAmount'].sum()
    assert by[('32411', NG_MFG)] == pytest.approx(110.0)  # 210 comparable -> 200
    assert by[('32411', STILL_GAS)] == pytest.approx(90.0)
    assert out[out['SectorProducedBy'] == '327310'][
        'FlowAmount'
    ].sum() == pytest.approx(50.0)
    assert out[out['SectorProducedBy'] == '311']['FlowAmount'].sum() == pytest.approx(
        25.0
    )
    pd.testing.assert_series_equal(
        fbs.groupby('MetaSources')['FlowAmount'].sum(),
        out.groupby('MetaSources')['FlowAmount'].sum(),
    )
    labels = out.groupby('AttributionSources')['FlowAmount'].sum()
    assert labels[gf.FLOOR_ATTRIBUTION] == pytest.approx(5.0)
    assert labels[gf.CEILING_ATTRIBUTION] == pytest.approx(5.0)


def test_donors_are_held_at_their_ghgrp_co2() -> None:
    """A donor whose CO2e slack is methane gives no more than its CO2 slack."""
    have = pd.Series({'a': 0.0, 'gassy': 100.0, 'plain': 100.0})
    floor = pd.Series({'a': 30.0, 'gassy': 50.0, 'plain': 50.0})
    pool = pd.DataFrame(
        {'Natural Gas': [1.0, 50.0, 50.0]}, index=['a', 'gassy', 'plain']
    )
    # 'gassy' has 50 of CO2e slack but only 5 of CO2 above its GHGRP CO2.
    co2_slack = pd.Series({'gassy': 5.0, 'plain': 50.0})
    add, give, _ = gf.floor_moves(have, floor, pool, co2_slack=co2_slack)
    assert give.loc['gassy'].sum() <= 5.0 + 1e-12
    assert give['Natural Gas'].sum() == pytest.approx(30.0)


def test_floor_fill_is_limited_by_room_under_the_ceiling() -> None:
    """A capped sector short in CO2e by its CH4/N2O gets CO2 only up to its
    ceiling; the rest of the gap is not filled."""
    have = pd.Series({'paper': 14.0, 'donor': 100.0})
    floor = pd.Series({'paper': 16.0})  # CO2e
    pool = pd.DataFrame({'Natural Gas': [10.0, 100.0]}, index=['paper', 'donor'])
    room = pd.Series({'paper': 0.5})  # CO2 ceiling minus comparable CO2
    add, give, _ = gf.floor_moves(have, floor, pool, max_add=room)
    assert add.loc['paper'].sum() == pytest.approx(0.5)
    assert give['Natural Gas'].sum() == pytest.approx(0.5)


def test_anchor_moves_take_within_headroom_and_give_back_to_trimmed() -> None:
    current = pd.Series(
        {('a', 'Natural Gas'): 30.0, ('b', 'Natural Gas'): 10.0, ('a', 'Coal'): 5.0}
    )
    headroom = pd.Series({'a': 100.0, 'b': 1.0})
    factor, short = gf.anchor_moves(
        pd.Series({'Natural Gas': 8.0, 'Coal': -2.0}), current, {'a'}, headroom
    )
    # b can give only 1 (its headroom), so a gives the other 7
    assert factor[('b', 'Natural Gas')] == pytest.approx(0.9)
    assert factor[('a', 'Natural Gas')] == pytest.approx(1 - 7 / 30)
    # a surplus goes back to the trimmed sector
    assert factor[('a', 'Coal')] == pytest.approx(1.4)
    assert short.sum() == pytest.approx(0.0)


def _ceiling_fbs() -> pd.DataFrame:
    return pd.DataFrame(
        [
            _row('32411', NG_MFG, 120.0),
            _row('32411', STILL_GAS, 90.0),
            _row('32411', 'UMD_GHGIA_T_3_11.petroleum_use', 7.0)
            | {'AttributionSources': 'Nowcast_Detail_Use_AfterRedef'},
            _row('327310', NG_MFG, 45.0),
            _row('311', NG_MFG, 20.0),
        ]
    )


def test_added_rows_keep_the_receiving_sectors_source_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A BEA construction row comes first in the activity set, so added rows are
    copied from it. The NAICS sectors that receive them stay labeled NAICS."""
    construction = _row('230301', NG_MFG, 50.0, sector_source_name='BEA_2017_Code')
    fbs = pd.concat([pd.DataFrame([construction]), _ceiling_fbs()], ignore_index=True)
    ghgrp = pd.Series({'324110': 200.0, '327310': 50.0})
    monkeypatch.setattr(gf, 'ghgrp_co2e_by_naics', lambda year, gases=None: ghgrp)
    cov = {'32411': 1.0, '327310': 0.9, '311': 0.5}
    monkeypatch.setattr(
        gf,
        'median_coverage',
        lambda codes: pd.Series([cov[c] for c in codes], index=codes),
    )
    out = gf.apply_ghgrp_sector_floor(fbs, gf.SPILL_ANCHOR_YEAR)
    added = out[
        out['AttributionSources'].isin([gf.FLOOR_ATTRIBUTION, gf.CEILING_ATTRIBUTION])
    ].set_index('AttributionSources')
    assert added['SectorProducedBy'].to_dict() == {
        gf.FLOOR_ATTRIBUTION: '327310',
        gf.CEILING_ATTRIBUTION: '311',
    }
    assert set(added['SectorSourceName']) == {'NAICS_2017_Code'}
    # the copied row keeps its own label and amount
    copied = out[out['SectorProducedBy'] == '230301']
    assert copied['SectorSourceName'].tolist() == ['BEA_2017_Code']
    assert copied['FlowAmount'].tolist() == [50.0]


@pytest.mark.parametrize(
    ('rate', 'refinery_ng', 'low_sector'),
    [
        (0.5, 105.0, 30.0),  # spill 10: refinery gives 5 more
        (0.1, 113.0, 22.0),  # spill 2: 3 goes back to the refinery
        (0.8, 103.0, 32.0),  # spill 16 wanted; refinery stops at its GHGRP total
    ],
)
def test_spill_before_the_anchor_year_follows_the_anchor_rate(
    monkeypatch: pytest.MonkeyPatch, rate: float, refinery_ng: float, low_sector: float
) -> None:
    """As the ceiling test: 10 trimmed, 5 to cement, 5 left over (rate 0.25 on
    the low-coverage sector's 20). Before the anchor year the spill is
    rate x 20, balanced at the refinery, whose 207 total stays >= 200."""
    fbs = _ceiling_fbs()
    ghgrp = pd.Series({'324110': 200.0, '327310': 50.0})
    monkeypatch.setattr(gf, 'ghgrp_co2e_by_naics', lambda year, gases=None: ghgrp)
    cov = {'32411': 1.0, '327310': 0.9, '311': 0.5}
    monkeypatch.setattr(
        gf,
        'median_coverage',
        lambda codes: pd.Series([cov[c] for c in codes], index=codes),
    )
    monkeypatch.setattr(gf, 'SPILL_ANCHOR_RATE', {'Natural Gas': rate})
    out = gf.apply_ghgrp_sector_floor(fbs, gf.SPILL_ANCHOR_YEAR - 1)
    by = out.groupby(['SectorProducedBy', 'MetaSources'])['FlowAmount'].sum()
    assert by[('32411', NG_MFG)] == pytest.approx(refinery_ng)
    assert by[('32411', STILL_GAS)] == pytest.approx(90.0)
    assert out[out['SectorProducedBy'] == '327310'][
        'FlowAmount'
    ].sum() == pytest.approx(50.0)
    assert out[out['SectorProducedBy'] == '311']['FlowAmount'].sum() == pytest.approx(
        low_sector
    )
    assert out[out['SectorProducedBy'] == '32411']['FlowAmount'].sum() >= 200.0 - 1e-9
    pd.testing.assert_series_equal(
        fbs.groupby('MetaSources')['FlowAmount'].sum(),
        out.groupby('MetaSources')['FlowAmount'].sum(),
    )


def test_ceiling_ignores_off_road_distillate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mining at its GHGRP CO2 with equipment diesel on top: the diesel is fuel
    GHGRP does not see, so nothing is trimmed and nothing spills."""
    distillate = 'UMD_GHGIA_T_3_11.petroleum_distillate'
    fbs = pd.DataFrame(
        [
            _row('212', NG_MFG, 100.0),
            _row('212', distillate, 30.0)
            | {'AttributionSources': 'Energy_industrial_distillate_national_2024'},
            _row('311', NG_MFG, 20.0),
            _row('311', distillate, 5.0)
            | {'AttributionSources': 'Energy_industrial_distillate_national_2024'},
        ]
    )
    ghgrp = pd.Series({'212': 100.0})
    monkeypatch.setattr(gf, 'ghgrp_co2e_by_naics', lambda year, gases=None: ghgrp)
    cov = {'212': 1.0, '311': 0.5}
    monkeypatch.setattr(
        gf,
        'median_coverage',
        lambda codes: pd.Series([cov[c] for c in codes], index=codes),
    )
    out = gf.apply_ghgrp_sector_floor(fbs, gf.SPILL_ANCHOR_YEAR)
    pd.testing.assert_series_equal(
        fbs.groupby(['SectorProducedBy', 'MetaSources'])['FlowAmount'].sum(),
        out.groupby(['SectorProducedBy', 'MetaSources'])['FlowAmount'].sum(),
    )
