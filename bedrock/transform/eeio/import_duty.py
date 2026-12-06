"""Import duty (``MDTY``) contained in each commodity's imports (#1356).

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

The scaling in step 3 is small, 0.15% in 2022 on ``v1.0.0_c7000c3``. It comes
from two places. Imports of noncomparable imports (``S00300``) and scrap
(``S00401``) have no Cornerstone row, and they carry $8M of duty. The Make tax
wedge puts slightly more on ``4200ID`` than the Supply table's ``MDTY`` total.
"""

from __future__ import annotations

import pandas as pd

#: The Cornerstone sector that carries customs duty as its output.
CUSTOMS_DUTY_SECTOR = '4200ID'

#: Largest rescale accepted in step 3, as a fraction of the total. A bigger gap
#: means the duty shares and the snapshot's imports come from different builds.
MAX_TOTAL_RESCALE = 0.01


def duty_share_by_sector(
    mcif: pd.Series[float], mdty: pd.Series[float], corresp: pd.DataFrame
) -> pd.Series[float]:
    """Duty as a share of port-valued imports, by Cornerstone sector.

    ``corresp`` is the column-normalized BEA-to-Cornerstone commodity
    correspondence (Cornerstone rows, BEA columns). Mapping duty and port value
    separately and then dividing weights each BEA commodity by its imports, so a
    BEA commodity split into several Cornerstone sectors passes its share to
    each of them. A sector with no port-valued imports gets share 0.
    """
    bea = list(corresp.columns)
    duty = corresp @ mdty.reindex(bea).fillna(0.0)
    port_value = corresp @ (mcif + mdty).reindex(bea).fillna(0.0)
    share = (duty / port_value.where(port_value > 0.0)).fillna(0.0)
    return share.clip(0.0, 1.0)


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
    ``0 <= duty <= imports``.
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
    over = duty > imports * (1.0 + 1e-12)
    if over.any():
        raise ValueError(
            f'duty exceeds imports in {sorted(duty[over].index)[:10]} after scaling'
        )
    duty.name = 'import_duty'
    return duty
