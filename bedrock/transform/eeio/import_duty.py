"""Duty, freight and insurance contained in each commodity's imports.

``import_duty_USA`` (#1356) and ``import_charges_USA`` (#1358).

BEA values US imports at the US port, ``MCIF + MDTY``, so the snapshot's import
rows (``Aimp @ q + yimp``) include customs duty. Ceda multiplies those rows by
duty-free foreign footprints, so it takes the duty out using this vector.

The nowcast builds ``MDTY`` by BEA detail commodity for every year from Census
duty rates (#579, #785). This module turns that into Cornerstone sectors:

1. Each Cornerstone sector's duty share is ``MDTY / (MCIF + MDTY)`` over the BEA
   commodities that map to it.
2. That share is applied to the snapshot's own import row, so the duty follows
   any repricing or rescaling those rows went through.
3. The vector is scaled to the ``4200ID`` entry of ``y_nab_USA``, the snapshot's
   total customs duty, so the two agree exactly.

The scaling in step 3 is small: 0.09-0.27% over 2017-2024 on
``v1.0.0_c7000c3``, 0.15% in 2022. It comes from three places:

- The Make tax wedge puts slightly more on ``4200ID`` than the Supply table's
  ``MDTY`` total ($59M in 2022).
- ``yimp_USA`` caps each commodity's final-demand import share at 1, so
  final-demand imports above final demand drop out of the import rows, with
  their duty: cars (``336111``) and used goods (``S00402``), $90M in 2022.
- Scrap (``S00401``) has duty but no Cornerstone row ($8M in 2022).
  Noncomparable imports (``S00300``) and the rest-of-world adjustment
  (``S00900``) carry no duty.
"""

from __future__ import annotations

import pandas as pd

#: The Cornerstone sector that carries customs duty as its output.
CUSTOMS_DUTY_SECTOR = '4200ID'

#: Largest rescale accepted in step 3, as a fraction of the total. A bigger gap
#: means the duty shares and the snapshot's imports come from different builds.
MAX_TOTAL_RESCALE = 0.01


def port_value_share_by_sector(
    part: pd.Series[float], port_value: pd.Series[float], corresp: pd.DataFrame
) -> pd.Series[float]:
    """``part`` as a share of port-valued imports, by Cornerstone sector.

    ``corresp`` is the column-normalized BEA-to-Cornerstone commodity
    correspondence (Cornerstone rows, BEA columns). Mapping the part and the
    port value separately and then dividing weights each BEA commodity by its
    imports, so a BEA commodity split into several Cornerstone sectors passes
    its share to each of them. A sector with no port-valued imports gets 0.

    Raises on a share outside ``[0, 1)``: it means the inputs are wrong, and
    clipping would hide it.
    """
    bea = list(corresp.columns)
    mapped_part = corresp @ part.reindex(bea).fillna(0.0)
    mapped_value = corresp @ port_value.reindex(bea).fillna(0.0)
    share = (mapped_part / mapped_value.where(mapped_value > 0.0)).fillna(0.0)
    bad = share[(share < 0.0) | (share >= 1.0)]
    if not bad.empty:
        raise ValueError(f'share outside [0, 1) in {sorted(bad.index)[:10]}')
    return share


def _require_nonnegative(**columns: pd.Series[float]) -> None:
    for name, values in columns.items():
        negative = values[values < 0.0]
        if not negative.empty:
            raise ValueError(f'negative {name} in {sorted(negative.index)[:10]}')


def duty_share_by_sector(
    mcif: pd.Series[float], mdty: pd.Series[float], corresp: pd.DataFrame
) -> pd.Series[float]:
    """Duty as a share of port-valued imports (``MCIF + MDTY``), by sector.

    Raises on a negative ``MCIF`` or ``MDTY``.
    """
    _require_nonnegative(MCIF=mcif, MDTY=mdty)
    return port_value_share_by_sector(mdty, mcif + mdty, corresp)


def charge_share_by_sector(
    mcif: pd.Series[float],
    mdty: pd.Series[float],
    charge_rate: pd.Series[float],
    corresp: pd.DataFrame,
) -> pd.Series[float]:
    """Freight and insurance as a share of port-valued imports, by sector.

    ``charge_rate`` is freight and insurance over c.i.f. value by BEA
    commodity, so ``charge_rate * MCIF`` is the charge inside each commodity's
    ``MCIF``. Commodities without a rate (services) carry none. Raises on a
    negative ``MCIF``, ``MDTY`` or rate.
    """
    _require_nonnegative(MCIF=mcif, MDTY=mdty, rate=charge_rate)
    charges = charge_rate.reindex(mcif.index).fillna(0.0) * mcif
    return port_value_share_by_sector(charges, mcif + mdty, corresp)


#: Accepted range for the snapshot's charges over mapped Census ``GEN_CHA_YR``.
#: The ratio is 0.91-0.93 in 2017-2024 on ``v1.0.0_c7000c3``: below 1 because
#: some charged commodities have no Cornerstone row and conditioning moves
#: ``MCIF``. Outside the range means a broken crosswalk or a partial Census pull.
#: The top allows for conditioning that raises ``MCIF`` above Census.
CHARGES_TO_CENSUS_RANGE = (0.80, 1.05)


def check_charges_against_census(charges_total: float, census_total: float) -> None:
    """Raise when the charges total falls outside :data:`CHARGES_TO_CENSUS_RANGE`."""
    if census_total <= 0.0:
        raise ValueError(f'mapped Census import charges are {census_total:,.0f}')
    ratio = charges_total / census_total
    low, high = CHARGES_TO_CENSUS_RANGE
    if not low <= ratio <= high:
        raise ValueError(
            f'import charges {charges_total:,.0f} are {ratio:.1%} of mapped Census '
            f'GEN_CHA_YR {census_total:,.0f}, outside {low:.0%}-{high:.0%}: check '
            'the crosswalk and the Census pull'
        )


def allocate_import_charges(
    share: pd.Series[float],
    imports: pd.Series[float],
    duty: pd.Series[float],
) -> pd.Series[float]:
    """Freight and insurance in each sector's imports, ``share * imports``.

    Raises unless ``0 <= charges`` and ``duty + charges < imports`` wherever
    imports are positive. The bound is strict because ceda rejects a removal
    that reaches the import row.
    """
    imports = imports.astype(float)
    if (imports < 0.0).any():
        bad = imports[imports < 0.0]
        raise ValueError(f'negative imports in {sorted(bad.index)[:10]}')
    charges = share.reindex(imports.index).fillna(0.0) * imports
    removed = charges + duty.reindex(imports.index).fillna(0.0)
    over = (imports > 0.0) & (removed >= imports)
    if over.any():
        raise ValueError(
            f'duty and charges reach imports in {sorted(charges[over].index)[:10]}'
        )
    charges.name = 'import_charges'
    return charges


def allocate_import_duty(
    share: pd.Series[float],
    imports: pd.Series[float],
    total_duty: float,
    *,
    max_rescale: float = MAX_TOTAL_RESCALE,
) -> pd.Series[float]:
    """Duty in each sector's imports, scaled to sum to ``total_duty``.

    ``imports`` is the snapshot's own import row by sector, ``Aimp @ q + yimp``.
    Raises when the scaling needed exceeds ``max_rescale`` or the result breaks
    ``0 <= duty < imports`` where imports are positive. The bound is strict
    because ceda rejects ``duty >= imports``.
    """
    imports = imports.astype(float)
    if (imports < 0.0).any():
        bad = imports[imports < 0.0]
        raise ValueError(f'negative imports in {sorted(bad.index)[:10]}')
    raw = share.reindex(imports.index).fillna(0.0) * imports
    raw_total = float(raw.sum())
    if total_duty < 0.0:
        raise ValueError(f'total duty is negative: {total_duty:,.0f}')
    if raw_total <= 0.0:
        if total_duty > 0.0:
            raise ValueError(
                f'no duty in the import rows to scale to a total of {total_duty:,.0f}'
            )
        return raw
    factor = total_duty / raw_total
    if abs(factor - 1.0) > max_rescale:
        raise ValueError(
            f'duty in the import rows is {raw_total:,.0f}, the {CUSTOMS_DUTY_SECTOR} '
            f'total is {total_duty:,.0f}: a {factor - 1.0:+.2%} rescale exceeds '
            f'{max_rescale:.0%}, so the shares and the imports do not match'
        )
    duty = raw * factor
    over = (imports > 0.0) & (duty >= imports)
    if over.any():
        raise ValueError(
            f'duty reaches imports in {sorted(duty[over].index)[:10]} after scaling'
        )
    duty.name = 'import_duty'
    return duty
