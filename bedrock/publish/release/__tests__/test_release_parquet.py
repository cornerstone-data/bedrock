"""The release parquet: every year's matrices and vectors, one row per cell."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from bedrock.publish.release.parquet import (
    long_frame,
    read_cells,
    read_matrix,
    write_matrices,
)

CODES = pd.Index(['211000', '1111A0'], name='sector')
A = pd.DataFrame([[0.1, 0.0], [0.2, 0.3]], index=CODES, columns=CODES)
N = pd.DataFrame(
    [[1.0, 2.0]], index=pd.Index(['Total GHGs'], name='indicator'), columns=CODES
)
Q = pd.Series([5.0, 6.0], index=CODES, name='q')
SHARES = pd.DataFrame(
    {
        'Sector': ['211000', '211000', '1111A0'],
        'Country': ['Canada', 'Mexico', 'Canada'],
        'CountryShare': [0.6, 0.4, 1.0],
    }
)


def _values(scale: float) -> dict[str, pd.DataFrame | pd.Series]:
    return {'A': A * scale, 'n': N, 'q': Q, 'import_shares': SHARES}


def test_long_frame_keeps_zeros() -> None:
    cells = long_frame(2024, _values(1.0))
    assert set(cells['matrix']) == {'A', 'n', 'q', 'import_shares'}
    assert len(cells) == 4 + 2 + 2 + 3
    assert (cells['value'] == 0.0).sum() == 1  # A's zero is kept
    assert cells.loc[cells['matrix'] == 'q', 'column'].isna().all()


def test_years_replace_their_own_rows(tmp_path: Path) -> None:
    path = str(tmp_path / 'm.parquet')
    for year, scale in ((2024, 1.0), (2017, 2.0), (2024, 3.0)):
        write_matrices(path, year, _values(scale))
    cells = read_cells(path)
    assert sorted(set(cells['year'])) == [2017, 2024]
    assert len(cells) == 2 * 11
    A_2024 = read_matrix(path, 2024, 'A')
    assert isinstance(A_2024, pd.DataFrame)
    pd.testing.assert_frame_equal(A_2024, A * 3.0, check_names=False)
    A_2017 = read_matrix(path, 2017, 'A')
    assert isinstance(A_2017, pd.DataFrame)
    pd.testing.assert_frame_equal(A_2017, A * 2.0, check_names=False)


def test_read_matrix_gives_back_each_shape(tmp_path: Path) -> None:
    path = str(tmp_path / 'm.parquet')
    write_matrices(path, 2024, _values(1.0))
    n = read_matrix(path, 2024, 'n')
    assert isinstance(n, pd.DataFrame)
    assert n.index.tolist() == ['Total GHGs'] and n.columns.tolist() == [
        '211000',
        '1111A0',
    ]
    q = read_matrix(path, 2024, 'q')
    assert isinstance(q, pd.Series)
    assert q.tolist() == [5.0, 6.0] and q.index.tolist() == ['211000', '1111A0']
    shares = read_matrix(path, 2024, 'import_shares')
    assert isinstance(shares, pd.DataFrame)
    assert shares.columns.tolist() == ['Canada', 'Mexico']
    assert list(shares.loc['211000']) == [0.6, 0.4]
    assert pd.isna(shares.loc['1111A0', 'Mexico'])  # not imported from there
    with pytest.raises(KeyError, match='L'):
        read_matrix(path, 2024, 'L')
