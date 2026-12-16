"""The Data Dictionary sheet: what each field of the table sheets means.

Matrices and vectors need no entries: Contents gives what their rows and
columns are. Tables are records with named fields, so each field is defined
here, once per sheet it is in.
"""

from __future__ import annotations

import pandas as pd

DICTIONARY_COLUMNS: tuple[str, ...] = ('Term', 'Used in', 'Definition')

#: For each table sheet, its fields in order: (field, definition).
TABLE_FIELDS: dict[str, tuple[tuple[str, str], ...]] = {
    'commodities_meta': (
        (
            'Code',
            'BEA detail commodity code, as in the rows and columns of the matrices.',
        ),
        ('Name', 'The commodity\'s name.'),
    ),
    'gases': (
        ('Gas', 'A gas row of the matrices.'),
        ('Name', 'The gas\'s name.'),
        ('Unit', 'Unit of the gas rows: kg CO2e, by IPCC AR6 100-year GWPs.'),
    ),
    'gwps': (
        ('Flowable', 'A greenhouse gas as measured, before it joins a gas row.'),
        ('Gas', 'The gas row of the matrices that the flowable is added to.'),
        (
            'GWP100',
            'kg CO2e per kg of the flowable, IPCC AR6, 100 years. HFCs and PFCs '
            'come as kg CO2e already, so their GWP is 1.',
        ),
    ),
    'import_shares': (
        ('Sector', 'Commodity code; see commodities_meta.'),
        ('Country', 'Country the imports come from.'),
        (
            'CountryShare',
            'The country\'s share of US imports of the commodity, industry and '
            'final use together; the shares of each commodity sum to 1.',
        ),
    ),
}


def dictionary_frame() -> pd.DataFrame:
    """One row per field of each table sheet, sheets in alphabetical order."""
    rows = [
        (field, sheet, definition)
        for sheet in sorted(TABLE_FIELDS, key=str.lower)
        for field, definition in TABLE_FIELDS[sheet]
    ]
    return pd.DataFrame(rows, columns=list(DICTIONARY_COLUMNS))
