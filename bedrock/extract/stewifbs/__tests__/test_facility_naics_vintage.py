"""Facility NAICS from other vintages are recoded to NAICS 2017 (#1042)."""

from __future__ import annotations

import pandas as pd
import pytest

import bedrock.extract.stewifbs.facility_combustion as fc
from bedrock.extract.stewifbs.facility_combustion import (
    naics_to_2017,
    photo_merge_priors_from_ghgrp,
    recode_naics_to_2017,
    sticky_photo_merge_naics,
)


@pytest.mark.parametrize(
    ('reported', 'expected'),
    [
        # NAICS 2022, from GHGRP/NEI 2022 on
        ('322120', '322121'),  # paper mills
        ('212115', '212112'),  # underground coal mining
        ('212390', '212391'),  # other nonmetallic mineral mining
        # NAICS 2012 and 2007, in GHGRP 2017
        ('211111', '211120'),  # oil and gas extraction
        ('331111', '331110'),  # iron and steel mills
        ('325181', '325180'),  # alkalies and chlorine
    ],
)
def test_other_vintages_recode_to_2017(reported: str, expected: str) -> None:
    assert naics_to_2017()[reported] == expected


def test_2017_codes_and_short_codes_are_unchanged() -> None:
    codes = pd.Series(['322121', '211130', '2111', '32731', 'nan', 331110.0])
    out = recode_naics_to_2017(codes)
    assert out.tolist() == ['322121', '211130', '2111', '32731', 'nan', '331110']


def test_no_recode_target_outside_2017() -> None:
    concordance = pd.read_csv(
        'bedrock/utils/mapping/naics/NAICS_Year_Concordance.csv', dtype=str
    )
    current = set(concordance['NAICS_2017_Code'].dropna())
    recode = naics_to_2017()
    assert not set(recode) & current
    assert set(recode.values()) <= current


def test_sticky_photo_merge_maps_333310_to_prior_detail() -> None:
    """History on 333316 then report 333310 sticky-maps to 333316 (#1309)."""
    fids = pd.Series(['xerox', 'orphan', 'already'])
    naics = pd.Series(['333310', '333310', '333316'])
    priors = {'xerox': '333316'}
    out = sticky_photo_merge_naics(fids, naics, priors)
    assert out.tolist() == ['333316', '333310', '333316']


def test_sticky_photo_merge_ignores_non_photo_prior() -> None:
    out = sticky_photo_merge_naics(
        pd.Series(['car']), pd.Series(['333310']), {'car': '336111'}
    )
    assert out.tolist() == ['333310']


def test_photo_merge_priors_drop_facility_after_non_photo_year(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A later non-photo NAICS clears an earlier photo prior."""
    by_year = {
        2017: pd.DataFrame(
            {'FacilityID': ['xerox', 'other'], 'NAICS': ['333316', '333316']}
        ),
        2018: pd.DataFrame(
            {'FacilityID': ['xerox', 'other'], 'NAICS': ['333316', '327310']}
        ),
    }

    def fake_facilities(
        inventory: str, year: int, download_if_missing: bool = True
    ) -> pd.DataFrame:
        assert inventory == 'GHGRP'
        return by_year[year]

    photo_merge_priors_from_ghgrp.cache_clear()
    monkeypatch.setattr(fc.stewi, 'getInventoryFacilities', fake_facilities)
    priors = photo_merge_priors_from_ghgrp(years=(2017, 2018))
    assert priors == {'xerox': '333316'}
    photo_merge_priors_from_ghgrp.cache_clear()
