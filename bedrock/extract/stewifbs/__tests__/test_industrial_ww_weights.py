"""Within-category industrial wastewater weights: mean of annual shares."""

from __future__ import annotations

import pandas as pd
import pytest

from bedrock.extract.stewifbs import stewiFBS


def _loads(rows: dict[tuple[str, str], float]) -> pd.Series:
    index = pd.MultiIndex.from_tuples(list(rows), names=['Metric', 'NAICS6'])
    return pd.Series(list(rows.values()), index=index)


@pytest.fixture
def fake_loads(monkeypatch: pytest.MonkeyPatch) -> None:
    by_year = {
        ('GHGRP', 2022): _loads(
            {('GHGRP_II', '311611'): 1.0, ('GHGRP_II', '311615'): 3.0}
        ),
        # 100x the 2022 load: a year's size must not weigh more than another's.
        ('GHGRP', 2023): _loads(
            {('GHGRP_II', '311611'): 300.0, ('GHGRP_II', '311615'): 100.0}
        ),
        # No target NAICS reports: the year is skipped.
        ('GHGRP', 2024): _loads({('GHGRP_II', '324110'): 5.0}),
    }

    def loads(inventory: str, year: int, _cod: tuple[str, ...]) -> pd.Series:
        return by_year[(inventory, year)]

    monkeypatch.setattr(stewiFBS, '_industrial_ww_loads', loads)


def test_weights_are_mean_of_annual_shares(fake_loads: None) -> None:
    weights = stewiFBS.industrial_ww_weights(
        {
            'Meat & Poultry': ('311611', '311615'),
            'Fruit & Vegetables': ('311411', '311421'),
            'Breweries': ('312120',),
        },
        {'GHGRP': [2022, 2023, 2024], 'DMR': []},
        (),
    )
    # 2022: 25/75, 2023: 75/25, 2024 skipped -> 50/50.
    assert weights['Meat & Poultry'] == pytest.approx({'311611': 0.5, '311615': 0.5})
    assert weights['Fruit & Vegetables'] == {'311411': 0.5, '311421': 0.5}
    assert weights['Breweries'] == {'312120': 1.0}


def test_weights_raise_without_any_loads(fake_loads: None) -> None:
    with pytest.raises(ValueError, match='no GHGRP_II loads'):
        stewiFBS.industrial_ww_weights(
            {'Meat & Poultry': ('311611', '311615')}, {'GHGRP': [2024], 'DMR': []}, ()
        )
