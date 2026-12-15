# UMD_GHGIA.py — University of Maryland GHG Inventory and Analysis
# !/usr/bin/env python3
# coding=utf-8
"""
Greenhouse Gas Inventory and Analysis (GHGIA) for the U.S.

UMD GHGIA emissions are reported on IPCC AR5 100-year GWPs
(https://ghgi.cgs.umd.edu/Web%20Content/Chapters/GHGIA_FullReport_2026.pdf).
Data: https://ghgi.cgs.umd.edu/data.html
"""

import os
import posixpath
import re
from typing import Any, List, cast

import numpy as np
import pandas as pd
import stewi

from bedrock.extract.epa.EPA_GHGI import allocate_industrial_combustion
from bedrock.extract.flowbyactivity import FlowByActivity
from bedrock.extract.stewifbs.facility_combustion import (
    GHGRP_FLOW_MAP,
    build_facility_combustion,
    gas_distribution_plant_fuel,
)
from bedrock.transform.flowbyfunctions import (
    assign_fips_location_system,
    load_fba_w_standardized_units,
)
from bedrock.transform.ghg import ghgrp_subpart_w
from bedrock.utils.emissions.gwp import GWP100_AR5, GWP100_AR5_FULL, GWP100_AR6_FULL
from bedrock.utils.io.gcp import download_gcs_file
from bedrock.utils.io.gcp_paths import gcs_extract_input_path
from bedrock.utils.io.local_extract_input_data import local_dir_for_gcs_sub_bucket
from bedrock.utils.logging.flowsa_log import log

UMD_SOURCE_PREFIX = 'UMD_GHGIA_T_'

# Applied when a table omits these keys in UMD_GHGIA.yaml; explicit yaml entries override.
DEFAULT_UMD_TABLE_CLASS = 'Chemicals'
DEFAULT_UMD_TABLE_UNIT = 'MMT CO2e'
DEFAULT_UMD_TABLE_COMPARTMENT = 'air'

# Inventory-year columns share the same staged CSVs; GCS and local cache use this folder
# (``extract/input-data/UMD_GHGIA/{year}/`` on ``cornerstone-default``).
UMD_GHGIA_INPUT_LAYOUT_YEAR = '2024'


ANNEX_HEADERS = [
    'Total Consumption (TBtu)',
    'Adjustments (TBtu)',
    'Adjusted Consumption (TBtu)',
    'Emissions from Energy Use (MMT CO2 Eq.)',
]

# Annex 5 energy tables: Table A5.1-5 and A5.1-S1 through A5.1-S34
ANNEX_ENERGY_TABLES = ['A5-1-5'] + [f'A5-1-S{i}' for i in range(1, 35)]
# Wastewater annex share tables: Table A-5.19-S*.csv (hyphen after A)
ANNEX_WASTEWATER_SHARE_TABLES = [
    'A5-19-S10',
    'A5-19-S12',
    'A5-19-S14',
    'A5-19-S16',
]

# UMD tables that use a two-row CSV header (Annex A-style per UMD_GHGIA.yaml).
UMD_TWO_ROW_HEADER_TABLES = frozenset([*ANNEX_ENERGY_TABLES])

DROP_COLS = ['Unnamed: 0'] + list(
    pd.date_range(start='1990', end='2010', freq='YE').year.astype(str)
)

YEARS = list(pd.date_range(start='2010', end='2025', freq='YE').year.astype(str))


def _cell_get_name(value: str, default_flow_name: str) -> str:
    """
    Given a single string value (cell), separate the name and units.
    :param value: str
    :param default_flow_name: indicate return flow name string subset
    :return: flow name for row
    """
    if '(' not in value:
        return default_flow_name.replace('__type__', value.strip())
    return value[: value.find('(')].strip()


def _cell_get_units(value: str, default_units: str | float | None) -> str | float:
    """
    Given a single string value (cell), separate the name and units.
    :param value: str
    :param default_units: fallback when header has no parenthetical unit
        (YAML null → None → np.nan)
    :return: unit for row
    """
    if '(' not in value or ')' not in value:
        if default_units is None or (
            isinstance(default_units, float) and np.isnan(default_units)
        ):
            return np.nan
        return default_units
    return value[value.find('(') + 1 : value.rfind(')')].strip()


def series_separate_name_and_units(
    series: pd.Series,
    default_flow_name: str,
    default_units: str | float | None,
) -> dict[str, pd.Series]:
    """
    Given a series (such as a df column), split the contents' strings into a name and units.
    An example might be converting "Carbon Stored (MMT C)" into ["Carbon Stored", "MMT C"].

    :param series: df column
    :param default_flow_name: df column for flow name to be modified
    :param default_units: df column for units to be modified
    :return: str, flowname and units for each row in df
    """
    names = series.apply(lambda x: _cell_get_name(x, default_flow_name))
    units = series.apply(lambda x: _cell_get_units(x, default_units))
    return {'names': names, 'units': units}


def _read_yearly_annex_tables(
    df: pd.DataFrame,
) -> pd.DataFrame:
    """Special handling of ANNEX Energy Tables"""
    header_name = ''
    newcols = []  # empty list to have new column names
    dropcols = []
    for i in range(len(df.columns)):
        fuel_type = str(df.iloc[0, i])
        fuel_type = fuel_type.strip()

        col_name = df.columns[i][1]
        if df.iloc[:, i].isnull().all():
            # skip over mis aligned columns
            dropcols.append(i)
            continue
        if 'Unnamed' in col_name:
            column_name = header_name
        elif col_name in ANNEX_HEADERS:
            column_name = col_name
            header_name = col_name
        else:
            # Fallback assignment if col_name is not in ANNEX_HEADERS
            column_name = col_name.strip()
            header_name = column_name  # update the header_name for potential Unnamed columns later

        newcols.append(f'{column_name} - {fuel_type}')
        if 'Unnamed' not in col_name and col_name not in ANNEX_HEADERS:
            log.warning(f'Unknown column header encountered: {col_name}')

    df = df.drop(columns=df.columns[dropcols])
    df.columns = newcols  # assign column names
    df = df.iloc[1:, :]  # exclude first row
    df.dropna(how='all', inplace=True)
    fuel_col = df.columns[0]
    df = df[~df[fuel_col].astype(str).str.match(r'^(\+|Note:)', na=False)]
    return df.reset_index(drop=True)


def umd_ghgia_load(**kwargs: dict[str, Any]) -> List[pd.DataFrame]:
    """Load UMD GHGIA tables from GCS under extract/input-data/UMD_GHGIA/2024/; assign UMD_GHGIA_T_* SourceNames."""
    df_list = []
    table_dict = kwargs['config']['Tables'] | kwargs['config'].get('Annex', {})
    year = str(kwargs['year'])
    for chapter, tables in table_dict.items():
        for table, data in tables.items():
            if data.get('year') not in (None, year):
                # Skip tables when the year does not align with target year
                continue

            df = _load_umd_ghgia_table(
                table,
                chapter if chapter.startswith('Annex') else None,
            )
            # for some of the imported tables, cell A2 is blank, where in the EPA GHGI tables, the column is labeled
            # "Activity". We want to retain the activities, so give the column a header to prevent being dropped
            if (
                df is not None
                and table in kwargs['config'].get('source_activity_2', [])
                and 'Unnamed' in str(df.columns[0])
            ):
                df = df.rename(columns={df.columns[0]: 'Activity'})

            # Some tables have an empty column header, missing the final year label.
            # If the table includes sequential year columns, rename final column to the next year.
            if df is not None:
                cols = list(df.columns)
                year_cols = [int(c) for c in cols if str(c).isdigit()]
                if year_cols and 'Unnamed' in str(cols[-1]):
                    df = df.rename(columns={cols[-1]: str(year_cols[-1] + 1)})
            if df is not None and len(df.columns) > 1:
                years = YEARS.copy()
                years.remove(year)
                df = df.drop(columns=(DROP_COLS + years), errors='ignore')
                df['SourceName'] = f'{UMD_SOURCE_PREFIX}{table.replace("-", "_")}'
                df_list.append(df)

    return df_list


def _load_umd_ghgia_table(
    table: str,
    annex_folder: str | None = None,
) -> pd.DataFrame:
    """Load one UMD GHGIA CSV from GCS and apply table-specific reshape."""

    chapter_dir = {
        '1': 'Chapter 1 - Introduction',
        '2': 'Chapter 2 - Trends',
        '3': 'Chapter 3 - Energy',
        '4': 'Chapter 4 - IPPU',
        '5': 'Chapter 5 - Agriculture',
        '6': 'Chapter 6 - Land Use, Land Use-Change, and Forestry',
        '7': 'Chapter 7 - Waste',
        '9': 'Chapter 9 - Recalculations',
    }
    section = table.split('-')[0]
    annex_match = re.match(r'^A(\d+)', table)
    if annex_match:
        annex_num = annex_match.group(1)
        rest = table[len(f'A{annex_num}-') :]
        # Annex 3: Table A3-5.csv. Annex 5 energy: Table A5.1-S1.csv.
        # Annex 5.19 wastewater: Table A-5.19-S12.csv (hyphen after A).
        if annex_num == '3':
            csv_label = f'A{annex_num}-{rest}'
        elif rest.startswith('19-'):
            csv_label = f'A-{annex_num}.{rest}'
        else:
            csv_label = f'A{annex_num}.{rest}'
        rel = posixpath.join(
            'Annexes_v2_09282026',
            annex_folder or f'Annex {annex_num}',
            f'Table {csv_label}.csv',
        )
    elif section == 'A':
        rel = posixpath.join('Annex', f'Table {table}.csv')
    else:
        rel = posixpath.join(chapter_dir[section], f'Table {table}.csv')
    full = posixpath.join(
        gcs_extract_input_path('UMD_GHGIA', UMD_GHGIA_INPUT_LAYOUT_YEAR),
        rel,
    )
    gcs_sub_bucket, blob_name = posixpath.split(full)
    local_dir = local_dir_for_gcs_sub_bucket(gcs_sub_bucket)
    pth = os.path.join(local_dir, blob_name)
    if not os.path.isfile(pth):
        download_gcs_file(blob_name, gcs_sub_bucket, pth)

    use_two_row = table in UMD_TWO_ROW_HEADER_TABLES
    df = pd.read_csv(
        pth,
        skiprows=1,
        encoding='ISO-8859-1',
        thousands=',',
        header=[0, 1] if use_two_row else 0,
    )
    if table in ANNEX_ENERGY_TABLES:
        return _read_yearly_annex_tables(df)
    elif table == '3-8':  # todo - check if necessary
        # remove notes from column headers in some years (GHGI Table 3-13 analogue)
        cols = [c[:4] for c in list(df.columns[1:])]
        return df.rename(columns=dict(zip(df.columns[1:], cols)))
    elif table == '5-15':
        # only keep string after last slash, so update activities like Cereals/Wheat and Pulses/Other/Soybeans
        col = df.columns[0]
        df[col] = df[col].str.split('/').str[-1].str.strip()
        return df
    else:
        return df


def _get_unnamed_cols(df: pd.DataFrame) -> List[str]:
    """
    Get a list of all unnamed columns, used to drop them.
    :param df: df being formatted
    :return: list, unnamed columns
    """
    return [col for col in df.columns if 'Unnamed' in col]


def get_table_meta(source_name: str, config: dict[str, Any]) -> dict[str, Any]:
    """Find and return table meta from source_name."""
    suffix = source_name.removeprefix(UMD_SOURCE_PREFIX)
    td = (
        config.get('Annex', {})
        if '_A_' in source_name or re.match(r'^A\d', suffix)
        else config['Tables']
    )
    for chapter in td.keys():
        for k, v in td[chapter].items():
            if source_name.endswith(k.replace('-', '_')):
                meta = dict(v)
                if 'class' not in meta:
                    meta['class'] = DEFAULT_UMD_TABLE_CLASS
                if 'unit' not in meta:
                    meta['unit'] = DEFAULT_UMD_TABLE_UNIT
                if 'compartment' not in meta:
                    meta['compartment'] = DEFAULT_UMD_TABLE_COMPARTMENT
                return meta
    else:
        raise KeyError(f'Table meta not found for {source_name}')


def _is_consumption(source_name: str, config: dict[str, Any]) -> bool:
    """
    Determine whether the given source contains consumption or production data.
    :param source_name: df
    :return: True or False
    """
    if (
        'consum' in get_table_meta(source_name, config)['desc'].lower()
        and get_table_meta(source_name, config)['class'] != 'Chemicals'
    ):
        return True
    return False


def strip_char(text: str) -> str:
    """
    Removes the footnote chars from the text
    """
    text = text + ' '
    notes = [
        'f, g',
        ' a ',
        ' b ',
        ' c ',
        ' d ',
        ' e ',
        ' f ',
        ' g ',
        ' h ',
        ' i ',
        ' j ',
        ' k ',
        ' l ',
        ' b,c ',
        ' h,i ',
        ' f,g ',
        ')a',
        ')b',
        ')f',
        ')k',
        'b,c',
        'h,i',
        'a,b',
    ]
    for i in notes:
        if i in text:
            text_split = text.split(i)
            text = text_split[0]

    footnotes = {
        'Gasolineb': 'Gasoline',
        'Trucksa': 'Trucks',  # UMD 3-8
        'Trucksc': 'Trucks',
        'Boatsd': 'Boats',
        'Boatse': 'Boats',
        'Fuelsb': 'Fuels',
        'Fuelsf': 'Fuels',
        'Consumptiona': 'Consumption',
        'Aircraftb': 'Aircraft',  # UMD 3-8
        'Aircraftg': 'Aircraft',
        'Pipelinec': 'Pipeline',  # UMD 3-8
        'Pipelineh': 'Pipeline',
        'Pipelineg': 'Pipeline',
        'Electricityh': 'Electricity',
        'Electricityl': 'Electricity',
        'Ethanoli': 'Ethanol',
        'Biodieseli': 'Biodiesel',
        'Changee': 'Change',
        'Emissionsc': 'Emissions',
        'Equipmentc': 'Equipment',
        'Equipmentd': 'Equipment',
        'Equipmente': 'Equipment',
        'Totalf': 'Total',
        'Roadg': 'Road',
        'Otherf': 'Other',
        'Othere': 'Other',  # UMD 3-9
        'Railc': 'Rail',
        'Railb': 'Rail',  # UMD 3-9
        'Usesb': 'Uses',
        'Substancesd': 'Substances',
        'Territoriesa': 'Territories',
        'Roadb': 'Road',
        'Raile': 'Rail',
        'LPGf': 'LPG',
        'Gasf': 'Gas',
        'Gasolinec': 'Gasoline',
        'Gasolinef': 'Gasoline',
        'Fuelf': 'Fuel',
        'Amendmenta': 'Amendment',
        'Residue Nb': 'Residue N',
        'Residue Nd': 'Residue N',
        'Landa': 'Land',
        'Landb': 'Land',
        'landb': 'land',
        'landc': 'land',
        'landd': 'land',
        'Settlementsc': 'Settlements',
        'Wetlandse': 'Wetlands',
        'Settlementsf': 'Settlements',
        'Totali': 'Total',
        'Othersa': 'Others',
        'N?O': 'N2O',
        'N2Oc': 'N2O',
        'Distillate Fuel Oil (Diesel)': 'Distillate Fuel Oil',
        'Distillate Fuel Oil (Diesel': 'Distillate Fuel Oil',
        'Natural gas': 'Natural Gas',  # Fix capitalization inconsistency
        'HGLb': 'HGL',
        'Biofuels-Biodieselh': 'Biofuels-Biodiesel',
        'Biofuels-Ethanolh': 'Biofuels-Ethanol',
        'Commercial Aircraftb': 'Commercial Aircraft',  # new with UMD 3-8
        'Commercial Aircraftf': 'Commercial Aircraft',
        'Electricityk': 'Electricity',
        'Gasolinea': 'Gasoline',
        'International Bunker Fuelse': 'International Bunker Fuel',
        'Medium- and Heavy-Duty Trucksa': 'Medium- and Heavy-Duty Trucks',  # new with UMD 3-8
        'Medium- and Heavy-Duty Trucksb': 'Medium- and Heavy-Duty Trucks',
        'Recreational Boatsc': 'Recreational Boats',
        'Construction/Mining Equipmentf': 'Construction/Mining Equipment',
        'Non-Roadc': 'Non-Road',
        'Non-Roada': 'Non-Road',  # UMD 3-9
        'HFCsa': 'HFCs',
        'HFOsb': 'HFOs',
        'CO_{2}': 'CO2',
        'CH?^{c}': 'CH4',
        'CH4c': 'CH4',  # UMD 2-1
        'N_{2} O^{c}': 'N2O',
        'N_{2} O': 'N2O',
        'SF?': 'SF6',
        'NF?': 'NF3',
        'CH_{4}': 'CH4',
        'FK 5-1-12a': 'FK 5-1-12',
        'Total e,j': 'Total',
        'Naphtha (<401Â° F)': 'Naphtha (<401° F)',
        'Other Oil (>401Â° F)': 'Other Oil (>401° F)',
        'Geothermala': 'Geothermal',
        'Treatmenta': 'Treatment',  # UMD 7-5
        'Treatmentb': 'Treatment',  # UMD 7-5
        'Effluenta': 'Effluent',  # UMD 7-5
        'Effluentb': 'Effluent',  # UMD 7-5
    }
    text = re.sub(r'\^\{[a-zA-Z]\}', '', text)

    for key in footnotes:
        text = text.replace(key, footnotes[key])

    # Align temperature labels with FBS activity names (no degree glyph).
    text = text.replace('deg. F', 'F').replace('°', '').replace('Â', '')

    return ' '.join(text.split())  # remove extra spaces between words


def umd_ghgia_parse(
    *, df_list: List[pd.DataFrame], year: str, config: dict[str, Any], **_kwargs: Any
) -> List[pd.DataFrame]:
    """
    Combine, parse, and format the provided dataframes
    :param df_list: list of dataframes to concat and format
    :param year: year
    :param config: dictionary, items in FBA method yaml
    :return: df, parsed and partially formatted to flowbyactivity
        specifications
    """
    cleaned_list = []
    for df in df_list:
        source_name = df['SourceName'][0]
        suffix = source_name.removeprefix(UMD_SOURCE_PREFIX)
        table_name = suffix.replace('_', '-')
        log.info(f'Processing {source_name}')

        # Specify to ignore errors in case one of the drop_cols is missing.
        df = df.drop(columns=_get_unnamed_cols(df), errors='ignore')

        # Rename to "ActivityProducedBy" or "ActivityConsumedBy":
        if _is_consumption(source_name, config):
            df = df.rename(columns={df.columns[0]: 'ActivityConsumedBy'})
            df['ActivityProducedBy'] = 'None'
        else:
            df = df.rename(columns={df.columns[0]: 'ActivityProducedBy'})
            df['ActivityConsumedBy'] = 'None'

        df['FlowType'] = 'ELEMENTARY_FLOW'
        df['Location'] = '00000'

        id_vars = [
            'SourceName',
            'ActivityConsumedBy',
            'ActivityProducedBy',
            'FlowType',
            'Location',
        ]

        df.set_index(id_vars)

        meta = get_table_meta(source_name, config)

        if table_name in ANNEX_ENERGY_TABLES:
            df = df.melt(id_vars=id_vars, var_name='FlowName', value_name='FlowAmount')
            df['Year'] = year
            for index, row in df.iterrows():
                col_name = row['FlowName']
                acb = row['ActivityConsumedBy'].strip()
                name_split = col_name.split(' (')
                source = name_split[1].split('- ')[1]
                # Append column name after dash to activity
                activity = f'{acb.strip()} {name_split[1].split("- ")[1]}'

                df.at[index, 'Description'] = meta['desc']  # type: ignore[index]
                if name_split[0].startswith('Emissions'):
                    df.at[index, 'FlowName'] = meta['emission']  # type: ignore[index]
                    df.at[index, 'Unit'] = meta['emission_unit']  # type: ignore[index]
                    df.at[index, 'Class'] = meta['emission_class']  # type: ignore[index]
                    df.at[index, 'Compartment'] = meta['emission_compartment']  # type: ignore[index]
                    df.at[index, 'ActivityProducedBy'] = activity  # type: ignore[index]
                    df.at[index, 'ActivityConsumedBy'] = 'None'  # type: ignore[index]
                else:  # "Consumption"
                    df.at[index, 'FlowName'] = acb  # type: ignore[index]
                    df.at[index, 'FlowType'] = 'TECHNOSPHERE_FLOW'  # type: ignore[index]
                    df.at[index, 'Unit'] = meta['unit']  # type: ignore[index]
                    df.at[index, 'Class'] = meta['class']  # type: ignore[index]
                    df.at[index, 'ActivityProducedBy'] = 'None'  # type: ignore[index]
                    df.at[index, 'ActivityConsumedBy'] = source  # type: ignore[index]

        else:
            # Year-header tables (e.g. 3-14, 3-15) vs factor-header tables (e.g. A3-5).
            # year_cols: value columns whose first token is a 4-digit year.
            value_cols = [c for c in df.columns if c not in id_vars]
            year_cols = []
            for col in value_cols:
                token = str(col).strip().split()[0] if str(col).strip() else ''
                if token.isdigit() and len(token) == 4:
                    year_cols.append(col)
            if year_cols:
                # Standard years (one or more) as column headers
                df = df.melt(id_vars=id_vars, var_name='Year', value_name='FlowAmount')
            else:
                # No year headers — melt attribute/factor columns to FlowName
                df = df.melt(
                    id_vars=id_vars,
                    var_name=meta.get('melt_var'),
                    value_name='FlowAmount',
                )
                name_unit = series_separate_name_and_units(
                    df['FlowName'].str.split().str.join(' '),
                    meta['flow'],
                    meta['unit'],
                )
                df['FlowName'] = name_unit['names']
                df['Unit'] = name_unit['units']
                df['Year'] = year
                df['ActivityProducedBy'] = (
                    df['ActivityProducedBy'].astype(str).map(strip_char)
                )

        # set suppressed values to 0 but mark as suppressed
        # otherwise set non-numeric to nan
        try:
            flow_stripped = df['FlowAmount'].astype(str).str.strip()
            # mark '+' as suppressed, everything else NaN
            df['Suppressed'] = flow_stripped.where(flow_stripped == '+', np.nan)
            df['FlowAmount'] = (
                df['FlowAmount']
                .astype(str)
                .str.strip()
                .str.replace(',', '', regex=False)
                .infer_objects(copy=False)
            )
            df['FlowAmount'] = (
                df['FlowAmount']
                .replace('+', '0', regex=False)
                .infer_objects(copy=False)
            )
            df['FlowAmount'] = pd.to_numeric(df['FlowAmount'], errors='coerce')
            df = df.dropna(subset='FlowAmount')
        except AttributeError:
            # if no string in FlowAmount, then proceed
            df = df.dropna(subset='FlowAmount')

        if table_name not in ANNEX_ENERGY_TABLES:
            if 'Unit' not in df:
                df['Unit'] = meta.get('unit')
            if 'FlowName' not in df:
                df['FlowName'] = meta.get('flow')

            df['Class'] = meta.get('class')
            df['Description'] = meta.get('desc')
            df['Compartment'] = meta.get('compartment')
            # Energy/Other are activity quantities (like MECS), not air emissions.
            if meta.get('class') in ('Other', 'Energy'):
                df['FlowType'] = 'TECHNOSPHERE_FLOW'
                df['Compartment'] = None

        if 'Year' not in df.columns:
            df['Year'] = year
        else:
            df = df[df['Year'].astype(str).isin([year])]

        # Add DQ scores
        df['DataReliability'] = meta.get('data_reliability', 5)
        df['DataCollection'] = 1
        # Fill in the rest of the Flow by fields so they show "None" instead of nan
        df['MeasureofSpread'] = 'None'
        df['DistributionType'] = 'None'
        df['LocationSystem'] = 'None'
        df = assign_fips_location_system(df, str(year))

        # Define special table lists from config
        multi_chem_names: list[str] = config.get('multi_chem_names') or []
        multi_chem_names_activity_header: list[str] = (
            config.get('multi_chem_names_activity_header') or []
        )
        source_No_activity: list[str] = config.get('source_No_activity') or []
        source_activity_1: list[str] = config.get('source_activity_1') or []
        source_activity_1_fuel: list[str] = config.get('source_activity_1_fuel') or []
        source_activity_2: list[str] = config.get('source_activity_2') or []
        flat_activity_header: list[str] = config.get('flat_activity_header') or []
        rows_as_flows: list[str] = config.get('rows_as_flows') or []

        if (
            table_name in multi_chem_names
            or table_name in multi_chem_names_activity_header
        ):
            bool_apb = False
            bool_LULUCF = False
            apbe_value = ''
            flow_name_list = [
                'CO2',
                'CH4',
                'N2O',
                'NF3',
                'HFCs',
                'PFCs',
                'SF6',
                'NF3',
                'CH4 a',
                'N2O b',
                'CO',
                'NOx',
            ]
            for index, row in df.iterrows():
                apb_value = strip_char(row['ActivityProducedBy'])
                if 'CH4' in apb_value:
                    apb_value = 'CH4'
                elif 'N2O' in apb_value and apb_value != 'N2O from Product Uses':
                    apb_value = 'N2O'
                elif 'CO2' in apb_value:
                    apb_value = 'CO2'

                if apb_value in flow_name_list:
                    if bool_LULUCF:
                        df = df.drop(index)
                    else:
                        apbe_value = apb_value
                        df.loc[index, 'FlowName'] = apbe_value  # type: ignore[index]
                        df.loc[index, 'ActivityProducedBy'] = 'All activities'  # type: ignore[index]
                        bool_apb = True
                elif apb_value.startswith('LULUCF'):
                    df.loc[index, 'FlowName'] = 'CO2e'  # type: ignore[index]
                    df.loc[index, 'ActivityProducedBy'] = strip_char(apb_value)  # type: ignore[index]
                    bool_LULUCF = True
                elif apb_value.startswith(('Total', 'Net')):
                    df = df.drop(index)
                else:
                    apb_txt = cast(str, df.loc[index, 'ActivityProducedBy'])  # type: ignore[index]
                    apb_txt = strip_char(apb_txt)
                    df.loc[index, 'ActivityProducedBy'] = apb_txt  # type: ignore[index]
                    if bool_apb:
                        df.loc[index, 'FlowName'] = apbe_value  # type: ignore[index]

            if table_name in multi_chem_names_activity_header:
                desc = meta.get('desc', '')
                for sector in (
                    'Electric Power',
                    'Industrial',
                    'Residential and Commercial',
                ):
                    if sector in desc:
                        df['ActivityProducedBy'] = (
                            df['ActivityProducedBy'] + ' ' + sector
                        )
                        break

        elif table_name in flat_activity_header:
            desc = meta.get('desc', '')
            for append_act in (
                'Agricultural Soil Management',
                'NEU Fossil Fuel Consumption',
            ):
                if append_act in desc:
                    for index, row in df.iterrows():
                        apb_value = strip_char(cast(str, row['ActivityProducedBy']))
                        if apb_value.startswith('Total'):
                            df = df.drop(index)
                    df['ActivityProducedBy'] = (
                        df['ActivityProducedBy'] + ' ' + append_act
                    )
                    break

        elif table_name in source_No_activity:
            apbe_value = ''
            flow_name_list = ['Industry', 'Transportation', 'U.S. Territories']
            activity_col = 'ActivityProducedBy'
            if _is_consumption(source_name, config):
                activity_col = 'ActivityConsumedBy'
            for index, row in df.iterrows():
                unit = row['Unit']
                if unit.strip() == 'MMT  CO2':
                    df.loc[index, 'Unit'] = 'MMT CO2e'  # type: ignore[index]
                if df.loc[index, 'Unit'] != meta.get('unit', 'MMT CO2e'):  # type: ignore[index]
                    df = df.drop(index)
                else:
                    df.loc[index, 'FlowName'] = meta.get('flow')  # type: ignore[index]
                    # use .join and split to remove interior spaces
                    apb_value = ' '.join(row[activity_col].split())
                    apb_value = apb_value.replace('°', '')
                    if apb_value in flow_name_list:
                        # set header
                        apbe_value = apb_value
                        df.loc[index, activity_col] = (  # type: ignore[index]
                            f'{apbe_value} All activities'
                        )
                    else:
                        # apply header
                        apb_txt = strip_char(apb_value)
                        if apbe_value == 'U.S. Territories':
                            df = df.drop(index)
                            continue
                        df.loc[index, activity_col] = (  # type: ignore[index]
                            f'{apbe_value} {apb_txt}'
                        )
                    if 'Total' == apb_value or 'Total ' == apb_value:
                        df = df.drop(index)

        elif table_name in (source_activity_1 + source_activity_1_fuel):
            apbe_value = ''
            activity_subtotal_sector = [
                'Electric Power',
                'Industrial',
                'Commercial',
                'Residential',
                'U.S. Territories',
                'Transportation',
                'Exploration',
                'Production (Total)',
                'Refining',
                'Crude Oil Transportation',
                'Cropland',
                'Grassland',
            ]
            activity_subtotal_fuel = [
                'Gasoline',  # in UMD (3-8)
                'Distillate Fuel Oil',
                'Diesel Fuel',  # new for UMD (3-8)
                'Jet Fuel',  # in UMD (3-8)
                'Aviation Gasoline',
                'Residual Fuel Oil',
                'Natural Gas',
                'LPG',
                'Electricity',
                'Fuel Type/Vehicle Type',
                'Diesel On-Road',  # UMD 3-9
                'Alternative Fuel On-Road',  # UMD 3-10
                'Non-Road',
                'Gasoline On-Road',  # UMD 3-9
                'Distillate Fuel Oil',
            ]
            if table_name in source_activity_1:
                # Fuel listed first, sector nested — name rows "{Fuel} {Sector}".
                fuel_value = ''
                for index, row in df.iterrows():
                    apb_value = strip_char(row['ActivityProducedBy'])
                    if apb_value.startswith('Total') or apb_value.startswith('NO'):
                        df = df.drop(index)
                    elif apb_value in activity_subtotal_sector:
                        if fuel_value:
                            df.loc[index, 'ActivityProducedBy'] = (  # type: ignore[index]
                                f'{fuel_value} {apb_value}'
                            )
                        else:
                            df = df.drop(index)
                    else:
                        fuel_value = apb_value
                        df = df.drop(index)
            else:
                activity_subtotal = activity_subtotal_fuel
                after_Total = False
                for index, row in df.iterrows():
                    apb_value = strip_char(row['ActivityProducedBy'])
                    if apb_value in activity_subtotal or after_Total:
                        # set the header
                        apbe_value = apb_value
                        df.loc[index, 'ActivityProducedBy'] = f'All activities {apbe_value}'  # type: ignore[index]
                    else:
                        # apply the header
                        apb_txt = apb_value
                        if table_name == 'X-X':  # was EPA  3-10
                            # Separate Flows and activities for this table
                            df.loc[index, 'ActivityProducedBy'] = apbe_value  # type: ignore[index]
                            df.loc[index, 'FlowName'] = apb_txt  # type: ignore[index]
                        else:
                            df.loc[index, 'ActivityProducedBy'] = f'{apb_txt} {apbe_value}'  # type: ignore[index]
                    if apb_value.startswith('Total'):
                        df = df.drop(index)
                        after_Total = True

        elif table_name in source_activity_2:
            bool_apb = False
            apbe_value = ''
            flow_name_list = [
                'Explorationb',
                'Production',  # UMD 3-25
                'Processing',
                'Transmission and Storage',
                'Transportation',  # New: UMD 3-25
                'Distribution',
                'Post-Meter',
                'Crude Oil Transportation',
                'Refining',
                'Refineries',  # New: UMD 3-25
                'Exploration',  # UMD 3-25
                'Mobile AC',
                'Refrigerated Transport',
                'Comfort Cooling for Trains and Buses',
            ]
            for index, row in df.iterrows():
                apb_value = row['ActivityProducedBy']
                start_activity = row['FlowName']
                if apb_value.strip() in flow_name_list:
                    apbe_value = apb_value
                    if apbe_value == 'Explorationb':
                        apbe_value = 'Exploration'
                    df.loc[index, 'FlowName'] = start_activity  # type: ignore[index]
                    df.loc[index, 'ActivityProducedBy'] = apbe_value  # type: ignore[index]
                    bool_apb = True
                else:
                    if bool_apb:
                        df.loc[index, 'FlowName'] = start_activity  # type: ignore[index]
                        apb_txt = cast(str, df.loc[index, 'ActivityProducedBy'])  # type: ignore[index]
                        apb_txt = strip_char(apb_txt)
                        if apb_txt == 'Gathering and Boostingc':
                            apb_txt = 'Gathering and Boosting'
                        df.loc[index, 'ActivityProducedBy'] = (  # type: ignore[index]
                            f'{apbe_value} - {apb_txt}'
                        )
                    else:
                        apb_txt = cast(str, df.loc[index, 'ActivityProducedBy'])  # type: ignore[index]
                        apb_txt = strip_char(apb_txt)
                        df.loc[index, 'ActivityProducedBy'] = f'{apb_txt} {apbe_value}'  # type: ignore[index]
                if 'Total' == apb_value or 'Total ' == apb_value:
                    df = df.drop(index)

        elif table_name == 'A3-5':
            # Fuel stays published; Stored/Sequester/Consum → ACB, else APB.
            fuel = df['ActivityProducedBy']
            consumed = (
                df['FlowName']
                .astype(str)
                .str.contains('Stored|Sequester|Consum', case=False, regex=True)
            )
            df.loc[consumed, 'ActivityConsumedBy'] = fuel.loc[consumed]
            df.loc[consumed, 'ActivityProducedBy'] = 'None'

        elif table_name == 'A-69':  # TODO: EPA table, update for umd
            fuel_name = ''
            A_79_unit_dict = {
                'Natural Gas': 'trillion cubic feet',
                'Electricity': 'million kilowatt-hours',
            }
            df.loc[:, 'FlowType'] = 'TECHNOSPHERE_FLOW'
            for index, row in df.iterrows():
                if row['ActivityConsumedBy'].startswith(' '):
                    # indicates subcategory
                    df.loc[index, 'ActivityConsumedBy'] = strip_char(  # type: ignore[index]
                        cast(str, df.loc[index, 'ActivityConsumedBy'])  # type: ignore[index]
                    )
                    df.loc[index, 'FlowName'] = fuel_name  # type: ignore[index]
                else:
                    # fuel header
                    fuel_name = cast(str, df.loc[index, 'ActivityConsumedBy'])  # type: ignore[index]
                    fuel_name = strip_char(fuel_name.split('(')[0])
                    df.loc[index, 'ActivityConsumedBy'] = 'All activities'  # type: ignore[index]
                    df.loc[index, 'FlowName'] = fuel_name  # type: ignore[index]
                if fuel_name in A_79_unit_dict.keys():
                    df.loc[index, 'Unit'] = A_79_unit_dict[fuel_name]  # type: ignore[index]

        else:
            if table_name in ['4-31']:  # TODO: EPA code, update for umd?
                # Assign activity as flow for technosphere flows (GHGI Table 4-55 → UMD 4-31).
                df.loc[:, 'FlowType'] = 'TECHNOSPHERE_FLOW'
                df.loc[:, 'FlowName'] = df.loc[:, 'ActivityProducedBy']

            elif table_name in ['4-57', '4-62']:
                df = df.iloc[::-1]  # reverse the order for assigning APB
                for index, row in df.iterrows():
                    apb_value = strip_char(row['ActivityProducedBy'])
                    if apb_value.startswith('Total'):
                        # set the header
                        apbe_value = apb_value.replace('Total ', '')
                        df = df.drop(index)
                    else:
                        if apbe_value == 'N2O':
                            match = re.findall(r'\(.*?\)', apb_value)[0][1:-1]
                            df.loc[index, 'ActivityProducedBy'] = match  # type: ignore[index]
                            df.loc[index, 'FlowName'] = 'N2O'  # type: ignore[index]
                        else:
                            df.loc[index, 'ActivityProducedBy'] = apbe_value  # type: ignore[index]
                            df.loc[index, 'FlowName'] = apb_value  # type: ignore[index]
                df = df.iloc[::-1]  # revert the order

            elif table_name in rows_as_flows:
                # Table with flow names as Rows
                df.loc[:, 'FlowName'] = df.loc[:, 'ActivityProducedBy'].apply(
                    lambda x: strip_char(x)
                )
                df = df[~df['FlowName'].str.contains('Total')]
                df.loc[:, 'ActivityProducedBy'] = meta.get('activity')

            elif table_name in ['4-16'] + ANNEX_WASTEWATER_SHARE_TABLES:
                # Strip footnote letters, e.g. "Meat & Poultry (B, H)" / "Septic Systems (A)".
                for index, row in df.iterrows():
                    apb_value = strip_char(row['ActivityProducedBy'].split('(')[0])
                    df.loc[index, 'ActivityProducedBy'] = apb_value  # type: ignore[index]

        df['ActivityProducedBy'] = df['ActivityProducedBy'].str.strip()
        df['ActivityConsumedBy'] = df['ActivityConsumedBy'].str.strip()
        df['FlowName'] = df['FlowName'].str.strip()

        # Consumption tables attribute every row on ACB when "consum" is in the
        # table desc. Row names that include "production" still belong on APB.
        acb = df['ActivityConsumedBy'].astype(str)
        is_production_activity = acb.str.contains(
            'production', case=False, na=False
        ) & ~acb.isin(['None', 'nan', ''])
        df.loc[is_production_activity, 'ActivityProducedBy'] = acb.loc[
            is_production_activity
        ]
        df.loc[is_production_activity, 'ActivityConsumedBy'] = 'None'

        # Update location for terriory-based activities
        df.loc[
            (df['ActivityProducedBy'].str.contains('U.S. Territor'))
            | (df['ActivityConsumedBy'].str.contains('U.S. Territor')),
            'Location',
        ] = '99000'

        df.drop(df.loc[df['ActivityProducedBy'] == 'Total'].index, inplace=True)
        df.drop(df.loc[df['FlowName'] == 'Total'].index, inplace=True)

        df = df.loc[:, ~df.columns.duplicated()]
        # Remove commas from numbers again in case any were missed:
        df['FlowAmount'] = df['FlowAmount'].replace(',', '', regex=True)
        if len(df) == 0:
            log.warning(f'Error processing {table_name}')
        else:
            cleaned_list.append(df)

    return cleaned_list


def assign_lease_and_plant_natural_gas(
    fba: FlowByActivity, params: dict[str, Any]
) -> FlowByActivity:
    """Separate GHGRP lease/plant NG from the remainder of Natural Gas Industrial.

    Reads GHGRP subpart W lease-and-plant fuel CO2e for ``ghgrp_year``, takes
    that amount as a share of table 3-11 ``Natural Gas Industrial``, and splits
    it into activity ``Natural Gas Industrial - Lease and Plant``. The remainder
    stays on ``Natural Gas Industrial``.

    GHGRP are converted to CO2e with IPCC AR5 100-year GWPs to
    match UMD GHGIA reporting
    (https://ghgi.cgs.umd.edu/Web%20Content/Chapters/GHGIA_FullReport_2026.pdf).
    """
    year = int(params['year'])
    ghgrp_year = int(params['ghgrp_year'])
    flows = stewi.getInventory(
        'GHGRP', ghgrp_year, stewiformat='flowbyprocess', download_if_missing=True
    )
    lease_plant_mmt = 0.0
    if flows is not None and not getattr(flows, 'empty', True):
        gwp = {str(k): float(v) for k, v in GWP100_AR5.items()}
        combustion = flows[
            (flows['Process'] == 'C') & flows['FlowName'].isin(GHGRP_FLOW_MAP)
        ].copy()
        combustion['CO2e'] = combustion['FlowAmount'] * combustion['FlowName'].map(
            GHGRP_FLOW_MAP
        ).map(gwp)
        subpart_c = combustion.groupby('FacilityID')['CO2e'].sum()
        lease_plant_fuel = ghgrp_subpart_w.lease_and_plant_fuel(
            (ghgrp_year,), {ghgrp_year: subpart_c}
        )
        if not lease_plant_fuel.empty:
            lease_plant_mmt = float(lease_plant_fuel['CO2e'].sum()) / 1e9

    ng_industrial = fba['ActivityProducedBy'].astype(str) == 'Natural Gas Industrial'
    ng_industrial_total = float(fba.loc[ng_industrial, 'FlowAmount'].sum())
    if lease_plant_mmt <= 0:
        log.warning(
            f'No GHGRP lease and plant natural gas for {ghgrp_year}; '
            f'leaving Natural Gas Industrial intact'
        )
        return fba
    if ng_industrial_total <= 0:
        log.warning(
            f'No Natural Gas Industrial rows to split lease and plant fuel from in {year}'
        )
        return fba

    lease_plant_share = float(np.minimum(lease_plant_mmt / ng_industrial_total, 1.0))
    attributes_to_save = {
        attr: getattr(fba, attr) for attr in fba._metadata + ['_metadata']
    }
    lease_plant = fba.loc[ng_industrial].copy()
    lease_plant['FlowAmount'] = lease_plant['FlowAmount'] * lease_plant_share
    lease_plant['ActivityProducedBy'] = 'Natural Gas Industrial - Lease and Plant'
    remainder = fba.copy()
    remainder.loc[ng_industrial, 'FlowAmount'] = remainder.loc[
        ng_industrial, 'FlowAmount'
    ] * (1.0 - lease_plant_share)
    fba = FlowByActivity(pd.concat([remainder, lease_plant], ignore_index=True))
    for attr, value in attributes_to_save.items():
        setattr(fba, attr, value)
    log.info(
        f'Natural Gas Industrial - Lease and Plant: {lease_plant_mmt:.1f} MMT '
        f'from GHGRP ({100 * lease_plant_share:.1f}% of Natural Gas Industrial) '
        f'for {year}'
    )
    return fba


#: Table 3-11 activity holding natural gas used for hydrogen production (#1060).
HYDROGEN_ACTIVITY = 'Natural Gas Industrial - Hydrogen Production'


def assign_hydrogen_natural_gas(
    fba: FlowByActivity, params: dict[str, Any]
) -> FlowByActivity:
    """Separate hydrogen-production natural gas from manufacturing natural gas (#1060).

    The GHG Inventory has no hydrogen production category: the natural gas a
    hydrogen plant reforms is industrial natural gas consumption in EIA's data,
    so its CO2 sits in table 3-11 ``Natural Gas Industrial - Manufacturing``.
    That activity is spread on energy-survey (MECS) and facility fuel shares,
    and MECS counts feedstock as non-fuel use, so industrial gases (325120)
    received almost none of it while its plants report ~27 Mt under GHGRP
    subpart P. Take the subpart P CO2e for ``ghgrp_year`` (AR5, as UMD GHGIA)
    out of manufacturing natural gas as activity :data:`HYDROGEN_ACTIVITY`; the
    method attributes it to the reporting plants' own sectors.
    """
    year = int(params['year'])
    ghgrp_year = int(params['ghgrp_year'])
    flows = stewi.getInventory(
        'GHGRP', ghgrp_year, stewiformat='flowbyprocess', download_if_missing=True
    )
    hydrogen_mmt = 0.0
    if flows is not None and not getattr(flows, 'empty', True):
        gwp = {str(k): float(v) for k, v in GWP100_AR5.items()}
        p = flows[(flows['Process'] == 'P') & flows['FlowName'].isin(GHGRP_FLOW_MAP)]
        hydrogen_mmt = (
            float((p['FlowAmount'] * p['FlowName'].map(GHGRP_FLOW_MAP).map(gwp)).sum())
            / 1e9
        )
    ng_mfg = fba['ActivityProducedBy'].astype(str) == (
        'Natural Gas Industrial - Manufacturing'
    )
    ng_mfg_total = float(fba.loc[ng_mfg, 'FlowAmount'].sum())
    if hydrogen_mmt <= 0 or ng_mfg_total <= 0:
        log.warning(
            f'No GHGRP subpart P or no manufacturing natural gas for {year}; '
            'leaving it intact'
        )
        return fba

    share = float(np.minimum(hydrogen_mmt / ng_mfg_total, 1.0))
    attributes_to_save = {
        attr: getattr(fba, attr) for attr in fba._metadata + ['_metadata']
    }
    hydrogen = fba.loc[ng_mfg].copy()
    hydrogen['FlowAmount'] = hydrogen['FlowAmount'] * share
    hydrogen['ActivityProducedBy'] = HYDROGEN_ACTIVITY
    remainder = fba.copy()
    remainder.loc[ng_mfg, 'FlowAmount'] = remainder.loc[ng_mfg, 'FlowAmount'] * (
        1.0 - share
    )
    fba = FlowByActivity(pd.concat([remainder, hydrogen], ignore_index=True))
    for attr, value in attributes_to_save.items():
        setattr(fba, attr, value)
    log.info(
        f'{HYDROGEN_ACTIVITY}: {hydrogen_mmt:.1f} MMT from GHGRP subpart P '
        f'({100 * share:.1f}% of manufacturing natural gas) for {year}'
    )
    return fba


def split_activity_by_annex_shares(fba: FlowByActivity) -> FlowByActivity:
    """Split one activity into annex fuel rows using annex CO2 shares."""
    params = fba.config.get('clean_parameter') or {}
    activity = params.get('activity')
    annex_name = params.get('annex_fba')
    fuels = params.get('fuels')
    if not activity or not annex_name or not fuels:
        log.warning(
            'prepare_facilities_industrial_combustion missing '
            'activity/annex_fba/fuels; skipping petroleum split'
        )
        return fba

    fuel_list = [str(fuel) for fuel in fuels]
    annex_to_suffix = {f'{fuel} Industrial': fuel for fuel in fuel_list}
    annex_year = int(params.get('annex_year', params.get('year', fba['Year'].iloc[0])))
    annex = load_fba_w_standardized_units(
        datasource=str(annex_name),
        year=annex_year,
        download_FBA_if_missing=True,
    )
    fuel_co2 = annex.loc[
        (annex['FlowName'].astype(str) == 'CO2')
        & (annex['ActivityProducedBy'].astype(str).isin(annex_to_suffix))
        & (annex['FlowAmount'] > 0)
    ]
    fuel_totals = fuel_co2.groupby('ActivityProducedBy')['FlowAmount'].sum()
    if fuel_totals.empty or float(fuel_totals.sum()) <= 0:
        log.warning(
            f'No positive annex CO2 lines for {activity} in {annex_name} '
            f'{annex_year}; leaving activity intact'
        )
        return fba

    parent_mask = fba['ActivityProducedBy'].astype(str) == str(activity)
    if not parent_mask.any():
        return fba

    parent = fba.loc[parent_mask]
    rest = fba.loc[~parent_mask]
    denom = float(fuel_totals.sum())
    pieces: list[pd.DataFrame] = []
    for annex_activity, amount in fuel_totals.items():
        suffix = annex_to_suffix.get(str(annex_activity))
        if suffix is None:
            continue
        block = parent.copy()
        block['FlowAmount'] = block['FlowAmount'] * (float(amount) / denom)
        block['ActivityProducedBy'] = f'{activity} - {suffix}'
        pieces.append(block)
    if not pieces:
        return fba

    attributes_to_save = {
        attr: getattr(fba, attr) for attr in fba._metadata + ['_metadata']
    }
    fba = FlowByActivity(pd.concat([rest, *pieces], ignore_index=True))
    for attr, value in attributes_to_save.items():
        setattr(fba, attr, value)
    log.info(
        f'Split {activity} into {len(pieces)} annex fuels '
        f'({", ".join(p["ActivityProducedBy"].iloc[0] for p in pieces)})'
    )
    return fba


def prepare_facilities_industrial_combustion(
    fba: FlowByActivity, **_kwargs: Any
) -> FlowByActivity:
    """Facilities T_3_11 prep: mfg split, lease/plant and hydrogen gas, petroleum annex.

    clean_fba_before_activity_sets for the facilities nowcast methods.
    ``exclude_sectors`` is read from ``clean_parameter``. Manufacturing ratios
    use facility natural gas and coal. Petroleum is split on the annex fuel list.

    Required ``clean_parameter`` keys: ``year``, ``annex_fba``.
    Optional: ``nei_year``, ``annex_year``, ``ghgrp_year`` (default ``year``),
    ``exclude_sectors``.
    """
    clean_parameter = fba.config.get('clean_parameter')
    if clean_parameter is None:
        raise ValueError('clean_parameter is required in config')
    if 'year' not in clean_parameter:
        raise ValueError(
            'prepare_facilities_industrial_combustion requires clean_parameter.year'
        )
    if not clean_parameter.get('annex_fba'):
        raise ValueError(
            'prepare_facilities_industrial_combustion requires clean_parameter.annex_fba'
        )

    params = {
        **dict(clean_parameter),
        'ratio_source': 'facilities',
        'sector_prefixes': ['21', '22', '31', '32', '33'],
        'keep_flowables': ['Natural Gas', 'Coal'],
        'activity': 'Petroleum Industrial',
        'fuels': [
            'Still Gas',
            'Distillate Fuel Oil',
            'Petroleum Coke',
            'Motor Gasoline',
            'HGL',
            'Kerosene',
        ],
    }
    if 'annex_year' not in params:
        params['annex_year'] = params['year']
    if 'ghgrp_year' not in params:
        params['ghgrp_year'] = params['year']

    def _with_params(frame: FlowByActivity) -> FlowByActivity:
        frame.config = dict(getattr(frame, 'config', {}) or {})
        frame.config['clean_parameter'] = params
        return frame

    fba = _with_params(fba)
    fba = allocate_industrial_combustion(_with_params(fba))
    fba = assign_lease_and_plant_natural_gas(_with_params(fba), params)
    fba = assign_hydrogen_natural_gas(_with_params(fba), params)
    fba = split_activity_by_annex_shares(_with_params(fba))
    return fba


#: Table 3-8 activity holding pipeline natural gas burned at LNG export
#: terminals and gas distribution facilities (#1067).
LNG_ACTIVITY = 'Pipeline Natural Gas - LNG Liquefaction'
PIPELINE_NG_ACTIVITY = 'Pipeline Natural Gas'


def assign_lng_liquefaction_gas(
    fba: FlowByActivity, params: dict[str, Any]
) -> FlowByActivity:
    """Separate gas distribution facilities' fuel from pipeline natural gas (#1067).

    EIA counts the natural gas burned to liquefy LNG for export as pipeline and
    distribution use, so its CO2 sits in table 3-8 ``Pipeline Natural Gas``,
    attributed to pipelines (486). LNG export terminals report it to GHGRP
    under NAICS 221210 (gas distribution). Take that GHGRP CO2e for
    ``ghgrp_year`` (purchased natural gas at 221210 facilities, AR5 as UMD
    GHGIA) out of pipeline natural gas as activity :data:`LNG_ACTIVITY`; the
    method attributes it to the reporting facilities' sector.
    """
    year = int(params['year'])
    ghgrp_year = int(params.get('ghgrp_year', year))
    nei_year = int(params.get('nei_year', min(ghgrp_year, 2022)))
    union = build_facility_combustion(
        ghgrp_year,
        nei_year=nei_year,
        sector_prefixes=('22',),
        exclude_sectors=('221100',),
    )
    lng_mmt = float(gas_distribution_plant_fuel(union).sum()) / 1e9
    pipeline = fba['ActivityProducedBy'].astype(str) == PIPELINE_NG_ACTIVITY
    pipeline_total = float(fba.loc[pipeline, 'FlowAmount'].sum())
    if lng_mmt <= 0 or pipeline_total <= 0:
        log.warning(
            f'No GHGRP gas distribution plant fuel or no pipeline natural gas for '
            f'{year}; leaving pipeline natural gas intact'
        )
        return fba

    share = float(np.minimum(lng_mmt / pipeline_total, 1.0))
    attributes_to_save = {
        attr: getattr(fba, attr) for attr in fba._metadata + ['_metadata']
    }
    lng = fba.loc[pipeline].copy()
    lng['FlowAmount'] = lng['FlowAmount'] * share
    lng['ActivityProducedBy'] = LNG_ACTIVITY
    remainder = fba.copy()
    remainder.loc[pipeline, 'FlowAmount'] = remainder.loc[pipeline, 'FlowAmount'] * (
        1.0 - share
    )
    fba = FlowByActivity(pd.concat([remainder, lng], ignore_index=True))
    for attr, value in attributes_to_save.items():
        setattr(fba, attr, value)
    log.info(
        f'{LNG_ACTIVITY}: {lng_mmt:.1f} MMT from GHGRP gas distribution facilities '
        f'({100 * share:.1f}% of pipeline natural gas) for {year}'
    )
    return fba


def rewrite_residential_commercial_activity(
    fb: pd.DataFrame, **_kwargs: Any
) -> pd.DataFrame:
    """Stamp residential vs commercial names after T_3_12 attribution.

    Household sectors (``F01*``) take ``{fuel} Residential``. Every other
    sector takes ``{fuel} Commercial``. Coal stays ``Coal Residential and
    Commercial``; CEDA has no commercial coal source for these gases.
    """
    if 'ActivityProducedBy' not in fb.columns or 'SectorProducedBy' not in fb.columns:
        return fb
    activity = fb['ActivityProducedBy'].astype(str)
    household = fb['SectorProducedBy'].astype(str).str.startswith('F01')
    fuels = {
        'Natural Gas Residential and Commercial': 'Natural Gas',
        'Petroleum Residential and Commercial': 'Petroleum',
    }
    for lumped, fuel in fuels.items():
        mask = activity == lumped
        fb.loc[mask & household, 'ActivityProducedBy'] = f'{fuel} Residential'
        fb.loc[mask & ~household, 'ActivityProducedBy'] = f'{fuel} Commercial'
    return fb


def prepare_facilities_mobile_combustion(
    fba: FlowByActivity, **_kwargs: Any
) -> FlowByActivity:
    """Facilities T_3_8 prep: LNG terminal fuel out of pipeline natural gas (#1067).

    clean_fba_before_activity_sets for table 3-8 in the facilities nowcast
    methods. Required ``clean_parameter`` key: ``year``; optional
    ``ghgrp_year`` (default ``year``) and ``nei_year`` (default the NEI year
    held for the GHGRP year).
    """
    clean_parameter = fba.config.get('clean_parameter')
    if clean_parameter is None or 'year' not in clean_parameter:
        raise ValueError(
            'prepare_facilities_mobile_combustion requires clean_parameter.year'
        )
    return assign_lng_liquefaction_gas(fba, dict(clean_parameter))


def calc_per_fuel_emissions(fba: FlowByActivity, **_kwargs: Any) -> FlowByActivity:
    """Compute per-fuel NEU CO2 emissions (MMT CO2e)
    from Table 3-15 TBtu and Annex A3-5.

    FlowAmount becomes TBtu × coeff × (1 − fraction) × (44/12) / 1000.
    Rows with no sequestration fraction are dropped.
    """
    params = fba.config['clean_parameter']
    annex = load_fba_w_standardized_units(
        datasource=params['annex_fba'],
        year=int(params['annex_year']),
        download_FBA_if_missing=True,
    )
    # Coeff on APB; Fraction Sequestered on ACB (A3-5 extract split).
    coefficient = annex.loc[annex['FlowName'].str.startswith('Carbon Coefficient')][
        ['ActivityProducedBy', 'FlowAmount']
    ].rename(columns={'ActivityProducedBy': 'Fuel', 'FlowAmount': 'Coefficient'})
    sequestered = annex.loc[annex['FlowName'].str.startswith('Fraction Sequestered')][
        ['ActivityConsumedBy', 'FlowAmount']
    ].rename(columns={'ActivityConsumedBy': 'Fuel', 'FlowAmount': 'Fraction'})
    # Rename: A3-5 "Natural Gas" ↔ 3-15 "Natural Gas to Chemical Plants".
    factors = coefficient.merge(sequestered, how='left', on='Fuel').replace(
        {'Fuel': {'Natural Gas': 'Natural Gas to Chemical Plants'}}
    )

    # 3-15 fuels (ActivityConsumedBy); strip section headers for A3-5 join.
    merged = (
        fba.assign(
            Fuel=(
                fba['ActivityConsumedBy']
                .str.removeprefix('Industry ')
                .str.removeprefix('Transportation ')
            )
        )
        .merge(factors, how='left', on='Fuel')
        .dropna(subset=['Fraction'])
    )
    merged['FlowAmount'] = (
        merged['FlowAmount']
        * merged['Coefficient'].fillna(0)
        * (1 - merged['Fraction'])
        * (44 / 12)
        / 1000
    )
    merged['Unit'] = 'MMT CO2e'
    return merged.drop(columns=['Fuel', 'Coefficient', 'Fraction'])


def convert_co2e_to_mt_by_gwp(fba: FlowByActivity, **_kwargs: Any) -> FlowByActivity:
    """Convert MMT CO2e emissions to MT using clean_parameter.gwp (AR5 or AR6).

    Uses GWP100_*_CEDA (named F-gas GWPs). Plain GWP100_AR5/AR6 only have
    CO2/CH4/N2O/SF6. FlowName unchanged for FEDEFL; aliases are GWP keys only.
    """
    params = fba.config['clean_parameter']
    gwp_tables: dict[str, dict[str, float]] = {
        'AR5': {str(k): float(v) for k, v in GWP100_AR5_FULL.items()},
        'AR6': {str(k): float(v) for k, v in GWP100_AR6_FULL.items()},
    }
    gwp_table = gwp_tables[params['gwp']]
    gwp_keys = fba['FlowName'].replace(
        {
            'Perfluorocyclobutane': 'c-C4F8',
            'PFC-14 (Perfluoromethane)': 'CF4',
            'Nitrogen trifluoride': 'NF3',
            'Sulfur hexafluoride': 'SF6',
        }
    )
    return fba.assign(
        FlowAmount=fba['FlowAmount'] * 1e6 / gwp_keys.map(gwp_table),
        Unit='MT',
    )
