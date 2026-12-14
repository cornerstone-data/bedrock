"""Nested activity-set splits keep each parent sector total."""

from __future__ import annotations

import pandas as pd

from bedrock.transform.flowby import split_attributed_rows_by_nested_sets


def test_nested_set_split_preserves_sector_totals() -> None:
    attributed = pd.DataFrame(
        {
            'MetaSources': [
                'UMD_GHGIA_T_3_14.emissions',
                'UMD_GHGIA_T_3_14.emissions',
            ],
            'ActivityProducedBy': [
                'Emissions NEU Fossil Fuel Consumption',
                'Emissions NEU Fossil Fuel Consumption',
            ],
            'SectorProducedBy': ['325000', 'F01000'],
            'FlowAmount': [10.0, 4.0],
        }
    )
    nested = pd.DataFrame(
        {
            'MetaSources': [
                'UMD_GHGIA_T_3_15.coal',
                'UMD_GHGIA_T_3_15.natural_gas_neu',
                'UMD_GHGIA_T_3_15.coal',
            ],
            'ActivityProducedBy': [
                'Industry Industrial Coking Coal',
                'Industry Natural Gas to Chemical Plants',
                'Industry Industrial Coking Coal',
            ],
            'SectorProducedBy': ['325000', '325000', '325100'],
            'FlowAmount': [3.0, 1.0, 2.0],
        }
    )
    split = split_attributed_rows_by_nested_sets(
        attributed,
        nested,
        nested_source='UMD_GHGIA_T_3_15',
        stamp_nested_activity=True,
    )
    by_sector = split.groupby('SectorProducedBy')['FlowAmount'].sum()
    assert by_sector['325000'] == 10.0
    assert by_sector['F01000'] == 4.0
    assert set(split['MetaSources']) == {
        'UMD_GHGIA_T_3_14.coal',
        'UMD_GHGIA_T_3_14.natural_gas_neu',
    }
    household = split[split['SectorProducedBy'] == 'F01000']
    # F01000 is absent from the nested table, and no prefix of length >= 3
    # matches, so the household row uses the nested national mix
    # (coal 5 / 6, gas 1 / 6).
    coal = household.loc[
        household['MetaSources'] == 'UMD_GHGIA_T_3_14.coal', 'FlowAmount'
    ].sum()
    assert coal == 4.0 * (5.0 / 6.0)
