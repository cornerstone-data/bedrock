"""Every year's release matrices and vectors in one parquet file.

``Cornerstone_EEIO_v{major}_{minor}_US.parquet`` has one row per cell, in long
form, for every year built so far:

- ``year``: the model year.
- ``matrix``: the matrix or vector, named as its workbook sheet (``Ldom``, ``n``).
- ``row``: the row label: commodity code, gas or ``Total GHGs``.
- ``column``: the column label: a commodity code, or a country for
  ``import_shares``; null for a column vector (``q``, ``ydom``, ``e_fd``).
- ``value``: the value, 64-bit, in the unit the metadata gives for the matrix.

Zeros are kept, so a missing cell is never read as a zero. ``import_shares``
is stored as a commodity x country matrix of shares, with a cell only for each
country a commodity is imported from. The reference tables are left to the
workbook. The
dataset's metadata json is stored in the file's key-value metadata under
:data:`METADATA_KEY`, so the file carries its own key.

Each year's build replaces that year's rows and keeps the others, as the
metadata json does.
"""

from __future__ import annotations

import json
import os
import typing as ta

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

#: Key of the dataset's metadata json in the parquet file's metadata.
METADATA_KEY = b'cornerstone_metadata'
#: Long tables stored as a matrix: (row field, column field, value field).
LONG_TABLES: dict[str, tuple[str, str, str]] = {
    'import_shares': ('Sector', 'Country', 'CountryShare'),
}

_LABEL = pa.dictionary(pa.int16(), pa.string())
SCHEMA = pa.schema(
    [
        ('year', pa.int16()),
        ('matrix', _LABEL),
        ('row', _LABEL),
        ('column', _LABEL),
        ('value', pa.float64()),
    ]
)

#: What each parquet column holds; goes in the metadata json.
PARQUET_FIELDS: dict[str, str] = {
    'year': 'Model year.',
    'matrix': 'Matrix or vector, named as its sheet in the workbooks and in contents.',
    'row': 'Row label: commodity code, gas, or Total GHGs.',
    'column': (
        'Column label: a commodity code, or a country for import_shares; empty '
        'for a column vector.'
    ),
    'value': 'Value, in the unit given in contents for the matrix.',
}


def long_frame(
    year: int, values: ta.Mapping[str, pd.DataFrame | pd.Series]
) -> pd.DataFrame:
    """One row per cell of every matrix and vector of one year, zeros kept."""
    frames = []
    for name, value in values.items():
        if name in LONG_TABLES:
            assert isinstance(value, pd.DataFrame)
            row, column, share = LONG_TABLES[name]
            frame = pd.DataFrame(
                {
                    'row': value[row].astype(str).to_numpy(),
                    'column': value[column].astype(str).to_numpy(),
                    'value': value[share].to_numpy(dtype=float),
                }
            )
        elif isinstance(value, pd.Series):
            frame = pd.DataFrame(
                {
                    'row': value.index.astype(str),
                    'column': pd.Series(pd.NA, index=range(len(value)), dtype='string'),
                    'value': value.to_numpy(dtype=float),
                }
            )
        else:
            wide = value.copy()
            wide.index = wide.index.astype(str).rename('row')
            wide.columns = wide.columns.astype(str).rename(None)
            frame = wide.reset_index().melt(
                id_vars='row', var_name='column', value_name='value'
            )
        frame.insert(0, 'matrix', name)
        frames.append(frame)
    out = pd.concat(frames, ignore_index=True)
    out.insert(0, 'year', year)
    out['value'] = out['value'].astype('float64')
    return out


def write_matrices(
    path: str,
    year: int,
    values: ta.Mapping[str, pd.DataFrame | pd.Series],
    metadata: dict[str, ta.Any],
) -> None:
    """Add or replace one year in the dataset's parquet, keeping the others."""
    new = long_frame(year, values)
    if os.path.exists(path):
        old = read_cells(path)
        new = pd.concat([old[old['year'] != year], new], ignore_index=True)
    new['year'] = new['year'].astype('int16')
    new = new.sort_values(['year', 'matrix'], kind='stable', ignore_index=True)
    for c in ('matrix', 'row', 'column'):
        new[c] = new[c].astype('string')
    table = pa.Table.from_pandas(new, schema=SCHEMA, preserve_index=False)
    table = table.replace_schema_metadata(
        {METADATA_KEY: json.dumps(metadata, default=str).encode('utf-8')}
    )
    pq.write_table(table, path, compression='zstd', compression_level=9)


def read_cells(path: str, **filters: ta.Any) -> pd.DataFrame:
    """The long table, optionally only some cells, e.g. ``year=2024, matrix='Ldom'``."""
    table = pq.read_table(
        path, filters=[(k, '=', v) for k, v in filters.items()] or None
    )
    out = table.to_pandas()
    for c in ('matrix', 'row', 'column'):
        out[c] = out[c].astype(object)
    return out


def read_metadata(path: str) -> dict[str, ta.Any]:
    """The dataset's metadata json stored in the file."""
    meta = pq.read_schema(path).metadata or {}
    return ta.cast(dict[str, ta.Any], json.loads(meta[METADATA_KEY]))


def read_matrix(path: str, year: int, matrix: str) -> pd.DataFrame | pd.Series:
    """One matrix as a frame, or a column vector as a Series, in the written order."""
    cells = read_cells(path, year=year, matrix=matrix)
    if cells.empty:
        raise KeyError(f'no {matrix} for {year} in {path}')
    if cells['column'].isna().all():
        return pd.Series(
            cells['value'].to_numpy(),
            index=pd.Index(cells['row'].to_numpy()),
            name=matrix,
        )
    wide = cells.pivot(index='row', columns='column', values='value')
    return wide.reindex(
        index=pd.unique(cells['row']), columns=pd.unique(cells['column'])
    ).rename_axis(index=None, columns=None)
