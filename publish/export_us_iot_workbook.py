"""Export one year of the US input-output tables (IOTs) to Excel.

The IOTs here are the balanced Supply and Use tables (SUT) and the Make, Use,
Import and Margins tables (MUT).

One workbook, one sheet per table, all values in current US dollars:

* ``Supply_balanced`` and ``Use_balanced`` - the balanced detail SUTs (stored in
  millions of dollars, converted here to dollars).
* ``Make_`` / ``Use_`` / ``Import_`` / ``Margins_`` x ``before_redef`` / ``after_redef``
  - the nowcast detail MUT (stored in dollars).

Margins carry ``Industry Code`` and ``Commodity Code`` on every row.

Tables come from the stored parquets (local first, GCS if absent), at the vintage
named by ``nowcast_mut_vintage`` in the v1.0 config unless ``--vintage`` is given.

    python publish/export_us_iot_workbook.py --year 2024
    python publish/export_us_iot_workbook.py --check
"""

from __future__ import annotations

import argparse
import os

import pandas as pd

from bedrock.utils.config.settings import FBS_DIR
from bedrock.utils.economic.units import MILLION_CURRENCY_TO_CURRENCY
from bedrock.utils.io.gcp import download_gcs_file

DEFAULT_VINTAGE = 'v1.0.0_c7000c3'  # nowcast_mut_vintage in 2026_usa_cornerstone_v1_0
GCS_MUT_DIR = 'flowsa/NowcastMUT'
GCS_SUT_DIR = 'flowsa/BalancedSUT'
MUT_TABLES = ('Make', 'Use', 'Import', 'Margins')


def _read(name: str, gcs_dir: str) -> pd.DataFrame:
    path = os.path.join(str(FBS_DIR), name)
    if not os.path.exists(path):
        download_gcs_file(name, gcs_dir, path)
    return pd.read_parquet(path)


def build_sheets(year: int, vintage: str) -> dict[str, pd.DataFrame]:
    """Sheet name -> table in dollars, with the key columns as real columns."""
    sheets: dict[str, pd.DataFrame] = {}
    for label, name in (
        ('Supply_balanced', f'Balanced_Detail_Supply_{year}_{vintage}.parquet'),
        ('Use_balanced', f'Balanced_Detail_Use_SUT_{year}_{vintage}.parquet'),
    ):
        # Balanced SUTs are stored in $M; every other table is in $.
        df = _read(name, GCS_SUT_DIR).astype(float) * MILLION_CURRENCY_TO_CURRENCY
        sheets[label] = df.reset_index()
    for stage in ('before', 'after'):
        for table in MUT_TABLES:
            name = f'Nowcast_Detail_{table}_{stage}_redef_{year}_{vintage}.parquet'
            df = _read(name, GCS_MUT_DIR)
            sheets[f'{table}_{stage}_redef'] = df.reset_index()
    return sheets


def write_workbook(sheets: dict[str, pd.DataFrame], out: str) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(out)), exist_ok=True)
    with pd.ExcelWriter(out, engine='xlsxwriter') as writer:
        for name, df in sheets.items():
            key_cols = 2 if name.startswith('Margins') else 1
            df.to_excel(
                writer, sheet_name=name, index=False, freeze_panes=(1, key_cols)
            )


def check(sheets: dict[str, pd.DataFrame]) -> None:
    """Margins keys fully populated; SUTs on the same scale as the MUT (dollars)."""
    for name, df in sheets.items():
        if name.startswith('Margins'):
            keys = df[['Industry Code', 'Commodity Code']]
            assert keys.notna().all().all(), f'{name}: blank key cells'
    supply = (
        sheets['Supply_balanced']
        .set_index(sheets['Supply_balanced'].columns[0])
        .select_dtypes('number')
    )
    make = (
        sheets['Make_after_redef']
        .set_index(sheets['Make_after_redef'].columns[0])
        .select_dtypes('number')
    )
    ratio = make.to_numpy().sum() / supply.to_numpy().sum()
    assert 0.1 < ratio < 10, f'SUT vs Make scale off by {ratio:.3g}x'
    print(f'checks passed (Make total / Supply total = {ratio:.3f})')


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    p.add_argument('--year', type=int, default=2024)
    p.add_argument('--vintage', default=DEFAULT_VINTAGE)
    p.add_argument('--out', default=None)
    p.add_argument('--check', action='store_true', help='run sanity checks and exit')
    args = p.parse_args()
    sheets = build_sheets(args.year, args.vintage)
    check(sheets)
    if args.check:
        return
    out = args.out or (f'output/Cornerstone_USA_{args.year}_IOTs_{args.vintage}.xlsx')
    write_workbook(sheets, out)
    print(out)


if __name__ == '__main__':
    main()
