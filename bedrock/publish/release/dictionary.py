"""The Dictionary sheet: what each field, label, unit and symbol in the workbook means.

The Contents sheet describes each sheet; this defines the words it and the
tables use, so a reader needs nothing else to read the workbook.
"""

from __future__ import annotations

import pandas as pd

DICTIONARY_COLUMNS: tuple[str, ...] = ('Term', 'Used in', 'Definition')

#: Every field of the Contents sheet: (term, definition).
CONTENTS_FIELDS: tuple[tuple[str, str], ...] = (
    ('Sheet', 'Name of the sheet holding the table.'),
    ('Title', 'What the table is, in words.'),
    ('Rows', 'What the table\'s rows are: commodity, gas or indicator.'),
    ('Columns', 'What the table\'s columns are; empty for a vector (one column).'),
    ('Unit', 'Unit of every value in the table.'),
    ('Valuation', 'The price that the dollars in the table are at.'),
    ('Formula', 'How the table is computed from the others; symbols are defined here.'),
    ('Source', 'Which model computes the table.'),
    ('Description', 'What the table measures and how to read it.'),
    ('Shape', 'Number of rows x number of columns, or rows only for a vector.'),
)


def dictionary_frame(year: int) -> pd.DataFrame:
    """Every term, where it is used and what it means."""
    contents = [(term, 'Contents', text) for term, text in CONTENTS_FIELDS]
    labels = [
        (
            'commodity',
            'Rows, Columns',
            'A BEA detail commodity, by its code; the commodities_meta sheet '
            'names each one. Matrices with commodity rows and columns read as '
            'inputs (rows) per dollar of each commodity made (columns).',
        ),
        (
            'gas',
            'Rows',
            'One of seven greenhouse gas groups: CO2, CH4, N2O, HFCs, PFCs, SF6 '
            'and NF3, each in kg CO2e (flows sheet). The gwps sheet gives each '
            'flowable\'s group and GWP.',
        ),
        ('indicator', 'Rows', 'A total over the gas rows; here only Total GHGs.'),
        ('country', 'Rows', 'A country the US imports from, by its name.'),
        (
            'flowable',
            'Rows',
            'A greenhouse gas as measured, before it joins a gas row.',
        ),
        (
            'Total GHGs',
            'd, n, ndom, nimp, nimp_fd, n_margin',
            'The seven gas rows summed, in kg CO2e.',
        ),
    ]
    units = [
        ('USD', 'Unit', f'US dollars of {year}.'),
        ('kg CO2e', 'Unit', 'kilograms of CO2 equivalent, by IPCC AR6 100-year GWPs.'),
        ('USD/USD', 'Unit', 'Dollars of input per dollar of output.'),
        ('kg CO2e/USD', 'Unit', 'Emissions per dollar of the commodity.'),
        ('share', 'Unit', 'Fraction from 0 to 1.'),
        (
            'producer',
            'Valuation',
            'Producer price: what the producer receives, without trade and '
            'transport margins or taxes on the product.',
        ),
        (
            'US port value',
            'Valuation',
            'The value of an import at the US port: the customs value, plus '
            'freight, insurance and duty.',
        ),
    ]
    sources = [
        (
            'bedrock',
            'Source',
            'The Cornerstone US model, which builds the US input-output tables '
            'and emissions.',
        ),
        (
            'ceda',
            'Source',
            'The Cornerstone multi-regional model, which adds the other countries '
            'to the US model. The US matrices in it differ from the US model\'s '
            'own: it rebalances trade and adds international air and water CO2.',
        ),
        (
            'bedrock, from ceda inputs',
            'Source',
            'Computed by the US model from matrices of the multi-regional model.',
        ),
    ]
    symbols = [
        ('_mrio', 'Formula', 'Subscript for a matrix of the multi-regional model.'),
        (
            'A_mrio',
            'Formula',
            'Direct requirements of the multi-regional model: inputs from each '
            'country and commodity per dollar of each country and commodity.',
        ),
        (
            'M_mrio',
            'Formula',
            'Total emissions per dollar of each commodity made in each country, '
            'in the multi-regional model.',
        ),
        (
            'US',
            'Formula',
            'The United States, as a country of the multi-regional model.',
        ),
        ('c', 'Formula', 'A country exporting to the US.'),
        ('i, j', 'Formula', 'Commodities: i is a row and j a column.'),
        (
            '[i, j]',
            'Formula',
            'The cell in row i and column j; [:, j] is all of column j.',
        ),
        (
            'duty_i, duty_j',
            'Formula',
            'Customs duty on US imports of commodity i, as a share of its US port '
            'value.',
        ),
        (
            'charges_i, charges_j',
            'Formula',
            'Freight and insurance on US imports of commodity i, as a share of its '
            'US port value.',
        ),
        (
            'w_cj',
            'Formula',
            'Country c\'s share of US industries\' imports of commodity j.',
        ),
        ('w_fd,cj', 'Formula', 'Country c\'s share of US final users\' imports of j.'),
        ('E_ind', 'Formula', 'Emissions by gas and industry, in kg CO2e.'),
        ('x', 'Formula', 'Output of each industry, in USD.'),
        ('V', 'Formula', 'Make table: output of each commodity by each industry.'),
        ('I', 'Formula', 'The identity matrix.'),
        ('^-1', 'Formula', 'The inverse of a matrix.'),
        ('diag(q)', 'Formula', 'A matrix with q on its diagonal and zeros elsewhere.'),
        ('sum of B over gases', 'Formula', 'Each column summed over the gas rows.'),
    ]
    fields = [
        ('Sector', 'import_shares', 'Commodity code; see commodities_meta.'),
        ('Country', 'import_shares', 'Country the imports come from.'),
        (
            'CountryShare',
            'import_shares',
            'The country\'s share of US imports of the commodity, all uses.',
        ),
        ('Flowable', 'gwps, flows', 'A greenhouse gas as measured.'),
        ('Gas', 'gwps', 'The gas row of the matrices that the flowable is added to.'),
        (
            'GWP100',
            'gwps',
            'kg CO2e per kg of the flowable, IPCC AR6, 100 years. HFCs and PFCs '
            'come as kg CO2e already, so their GWP is 1.',
        ),
        ('Context', 'flows', 'Where the gas goes: emission to air.'),
        ('Unit', 'flows', 'Unit of the gas rows.'),
        ('Code', 'commodities_meta', 'BEA detail commodity code.'),
        ('Name', 'commodities_meta', 'The commodity\'s name.'),
    ]
    rows = contents + labels + units + sources + symbols + fields
    return pd.DataFrame(rows, columns=list(DICTIONARY_COLUMNS))
