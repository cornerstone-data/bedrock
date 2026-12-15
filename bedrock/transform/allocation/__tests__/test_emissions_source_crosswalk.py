"""Unit tests for minimal FBS -> ceda emissions-source tagging."""

from __future__ import annotations

import pandas as pd

from bedrock.transform.allocation.emissions_source_crosswalk import (
    add_co2e_columns,
    load_crosswalk,
    load_emissions_sources,
    tag_fbs_rows,
)


def test_ceda_emissions_source_catalog_has_123_codes() -> None:
    sources = load_emissions_sources()
    assert len(sources) == 123
    assert sources['code'].is_unique


def test_crosswalk_loads_against_catalog() -> None:
    cw = load_crosswalk()
    assert {'meta_source', 'activity', 'flowable', 'ceda_source', 'status'} <= set(
        cw.columns
    )


def test_tag_fbs_rows_prefers_more_specific_crosswalk() -> None:
    fbs = pd.DataFrame(
        {
            'MetaSources': ['M.a', 'M.a'],
            'ActivityProducedBy': ['Cement Production', 'Other'],
            'Flowable': ['Carbon dioxide', 'Carbon dioxide'],
            'SectorProducedBy': ['327310', '111'],
            'Unit': ['kg', 'kg'],
            'FlowAmount': [1.0, 1.0],
        }
    )
    cw = pd.DataFrame(
        {
            'meta_source': ['M.a', 'M.a'],
            'activity': ['*', 'Cement Production'],
            'flowable': ['Carbon dioxide', 'Carbon dioxide'],
            'ceda_source': ['co2_generic', 'co2_cement_production'],
            'status': ['mapped', 'mapped'],
            'note': ['', ''],
            'specificity': [5, 7],
        }
    )
    tagged = tag_fbs_rows(fbs, cw)
    by_act = tagged.set_index('ActivityProducedBy')['ceda_source']
    assert by_act['Cement Production'] == 'co2_cement_production'
    assert by_act['Other'] == 'co2_generic'


def test_baked_crosswalk_maps_four_families_and_drops_bundled() -> None:
    cw = load_crosswalk()
    baked = pd.DataFrame(
        {
            'MetaSources': [
                'UMD_GHGIA_T_3_8.direct_jet',
                'UMD_GHGIA_T_3_8.direct_jet',
                'UMD_GHGIA_T_3_12.residential_commercial_non_co2',
                'UMD_GHGIA_T_3_12.residential_commercial_non_co2',
                'UMD_GHGIA_T_3_14.coal',
                'UMD_GHGIA_T_5_10.direct.pasture',
                'UMD_GHGIA_T_5_10.indirect.fertilizer_use',
            ],
            'ActivityProducedBy': [
                'General Aviation Aircraft Aviation Gasoline',
                'General Aviation Aircraft Jet Fuel',
                'Natural Gas Residential',
                'Petroleum Commercial',
                'Industry Industrial Coking Coal',
                'Direct Agricultural Soil Management',
                'Indirect Agricultural Soil Management',
            ],
            'Flowable': [
                'Carbon dioxide',
                'Carbon dioxide',
                'Methane',
                'Nitrous oxide',
                'Carbon dioxide',
                'Nitrous oxide',
                'Nitrous oxide',
            ],
            'SectorProducedBy': ['481000'] * 7,
            'Unit': ['kg'] * 7,
            'FlowAmount': [1.0] * 7,
        }
    )
    tagged = tag_fbs_rows(baked, cw)
    assert set(tagged['status']) == {'mapped'}
    assert tagged['ceda_source'].tolist() == [
        'co2_transportation_aviation_gasoline',
        'co2_transportation_jet_fuel',
        'ch4_stationary_combustion_residential',
        'n2o_stationary_combustion_commercial_fuel_oil',
        'co2_non_energy_fuels_coal_coke',
        'n2o_agricultural_soil_management_grassland',
        'n2o_agricultural_soil_management_cropland_fertilizer',
    ]

    former = pd.DataFrame(
        {
            'MetaSources': [
                'UMD_GHGIA_T_3_8.direct_jet',
                'UMD_GHGIA_T_3_12.residential_commercial_non_co2',
                'UMD_GHGIA_T_3_12.residential_commercial_non_co2',
                'UMD_GHGIA_T_3_12.residential_commercial_non_co2',
                'UMD_GHGIA_T_3_12.residential_commercial_non_co2',
                'UMD_GHGIA_T_3_14.emissions',
                'UMD_GHGIA_T_5_10.direct',
                'UMD_GHGIA_T_5_10.indirect',
            ],
            'ActivityProducedBy': [
                'General Aviation Aircraft',
                'Natural Gas Residential and Commercial',
                'Petroleum Residential and Commercial',
                'Natural Gas Residential and Commercial',
                'Petroleum Residential and Commercial',
                'Emissions NEU Fossil Fuel Consumption',
                'Direct Agricultural Soil Management',
                'Indirect Agricultural Soil Management',
            ],
            'Flowable': [
                'Carbon dioxide',
                'Methane',
                'Methane',
                'Nitrous oxide',
                'Nitrous oxide',
                'Carbon dioxide',
                'Nitrous oxide',
                'Nitrous oxide',
            ],
            'SectorProducedBy': ['481000'] * 8,
            'Unit': ['kg'] * 8,
            'FlowAmount': [1.0] * 8,
        }
    )
    former_tagged = tag_fbs_rows(former, cw)
    assert 'bundled' not in set(former_tagged['status'])


def test_add_co2e_columns_prices_biogenic_ch4_and_keeps_gas_label() -> None:
    fbs = pd.DataFrame(
        {
            'MetaSources': [
                'UMD_GHGIA_T_7_5.industrial_ch4',  # wastewater: biogenic
                'UMD_GHGIA_T_7_5.domestic_treatment_ch4',  # septic: biogenic
                'UMD_GHGIA_T_2_S1.direct',  # coal mining: fossil
            ],
            'SectorProducedBy': ['311615', 'F01000', '212100'],
            'Flowable': ['Methane', 'Methane', 'Methane'],
            'FlowAmount': [1.0, 1.0, 1.0],
            'Unit': ['kg', 'kg', 'kg'],
        }
    )
    out = add_co2e_columns(fbs)
    assert out['co2e_ar6'].tolist() == [27.0, 27.0, 29.8]
    # AR5 has one CH4 GWP; it must not fall back to 1.0.
    assert out['co2e_ar5'].tolist() == [28.0, 28.0, 28.0]
    assert out['Flowable'].tolist() == ['Methane'] * 3
