"""Published USA derive entrypoints (A, B, y, C, D).

Two lanes:

- **Published** — functions in this module (``derive_*_usa``). Snapshots,
  waterfall, EF diagnostics, and other callers that want the configured
  electricity-reaggregation switch use these.
- **Deep helpers** — ``bedrock.transform.eeio.usa_matrices``
  (``derive_*``). V, U, VA, x, q, mixed-units A/B, and other
  intermediates with no facade twin.

There is no parallel CEDA / USEEIO full-matrix derive path behind these
facades; they always call the Cornerstone-schema implementation.
"""

from __future__ import annotations

import functools
import typing as ta

import pandas as pd

from bedrock.transform.eeio.usa_matrices import (
    derive_Aq_reaggregated,
    derive_Aq_scaled,
    derive_B,
    derive_B_reaggregated,
    derive_Y_and_trade_scaled,
    derive_y_nab,
    derive_y_nab_reaggregated,
    derive_ydom_and_yimp,
)
from bedrock.utils.emissions.characterization import build_ghg_characterization_matrix
from bedrock.utils.emissions.ghg import GHG
from bedrock.utils.schemas.single_region_types import (
    SingleRegionAqMatrixSet,
    SingleRegionYtotAndTradeVectorSet,
    SingleRegionYVectorSet,
)

if ta.TYPE_CHECKING:
    from bedrock.transform.eeio.footprint import FootprintParts
    from bedrock.transform.eeio.import_emission_factors import (
        CedaFiles,
        CedaUSFinalDemand,
        CedaUSMatrices,
        ImportEmissionFactors,
    )


def _reaggregation_published() -> bool:
    from bedrock.transform.eeio.sector_disagg_pipeline import (  # noqa: PLC0415
        electricity_reaggregation_enabled,
    )

    return electricity_reaggregation_enabled()


def _collapse_commodity_vector(values: pd.Series[float]) -> pd.Series[float]:
    from bedrock.transform.eeio.sector_disagg_pipeline import (  # noqa: PLC0415
        collapse_electricity_children_vector,
    )
    from bedrock.utils.schemas.cornerstone_schemas import (  # noqa: PLC0415
        CORNERSTONE_COMMODITIES,
    )

    return collapse_electricity_children_vector(values, codes=CORNERSTONE_COMMODITIES)


@functools.cache
def derive_B_usa() -> pd.DataFrame:
    """USA B for snapshots / diagnostics.

    With ``implement_electricity_reaggregation``, this is the published 405
    q-weighted collapse (G/T/D → 221100), matching Excel/SEF.
    """
    if _reaggregation_published():
        return derive_B_reaggregated()
    return derive_B()


def derive_Y_and_trade_usa() -> SingleRegionYtotAndTradeVectorSet:
    """Detail Y and trade vectors (summary→detail disaggregate + inflate).

    With ``implement_electricity_reaggregation``, collapses electricity
    children on each vector to match the published 405 commodity set.
    """
    yset = derive_Y_and_trade_scaled()
    if not _reaggregation_published():
        return yset
    return SingleRegionYtotAndTradeVectorSet(
        ytot=_collapse_commodity_vector(yset.ytot),
        exports=_collapse_commodity_vector(yset.exports),
        imports=_collapse_commodity_vector(yset.imports),
    )


@functools.cache
def derive_y_for_national_accounting_balance_usa() -> pd.Series[float]:
    """The back-computed ``y_nab = (I - A_dom) q``, snapshotted as ``y_nab_USA``.

    ⚠️ **Not an independent final demand**: ``L_dom @ y_nab = q`` by
    construction, so it cannot test the national balance. The balance uses
    ``derive_y_dom_from_use_final_demand``, read from the Use table (#1077).
    """
    if _reaggregation_published():
        return derive_y_nab_reaggregated()
    return derive_y_nab()


def derive_ydom_and_yimp_usa() -> SingleRegionYVectorSet:
    """ydom and yimp split, used to populate diagonal/off-diagonal Y_oecd."""
    yset = derive_ydom_and_yimp()
    if not _reaggregation_published():
        return yset
    return SingleRegionYVectorSet(
        ydom=_collapse_commodity_vector(yset.ydom),
        yimp=_collapse_commodity_vector(yset.yimp),
    )


@functools.cache
def derive_import_duty_usa() -> pd.Series[float]:
    """Import duty (``MDTY``) contained in each commodity's imports, snapshotted
    as ``import_duty_USA`` (#1356).

    Same sectors, dollar year and scaling as ``yimp_USA``. Each sector's duty is
    its ``MDTY / (MCIF + MDTY)`` share, from the balanced Supply table behind the
    configured MUT, times the snapshot's own import row ``Aimp @ q + yimp``,
    scaled to the ``4200ID`` entry of ``y_nab_USA``. Nowcast tables only: BEA's
    published path has no ``MDTY`` by commodity for the model year.
    """
    from bedrock.extract.iot.nowcast_mut_storage import (  # noqa: PLC0415
        load_nowcast_detail_supply_bridge_usa,
    )
    from bedrock.transform.eeio.import_duty import (  # noqa: PLC0415
        CUSTOMS_DUTY_SECTOR,
        allocate_import_duty,
        duty_share_by_sector,
    )
    from bedrock.transform.eeio.usa_expansion import (  # noqa: PLC0415
        commodity_corresp,
    )
    from bedrock.utils.config.usa_config import get_usa_config  # noqa: PLC0415

    if get_usa_config().usa_detail_io_source != 'nowcast':
        raise NotImplementedError(
            'import_duty_USA needs nowcast tables (MDTY by commodity); '
            f'usa_detail_io_source is {get_usa_config().usa_detail_io_source!r}'
        )
    bridge = load_nowcast_detail_supply_bridge_usa()
    share = duty_share_by_sector(bridge['MCIF'], bridge['MDTY'], commodity_corresp())
    aq = derive_Aq_usa()
    yimp = derive_ydom_and_yimp_usa().yimp
    imports = (aq.Aimp @ aq.scaled_q).add(yimp, fill_value=0.0)
    total = float(derive_y_for_national_accounting_balance_usa()[CUSTOMS_DUTY_SECTOR])
    duty = allocate_import_duty(share, imports, total)
    duty.index.name = 'sector'
    duty.name = None
    return duty


@functools.cache
def derive_import_charges_usa() -> pd.Series[float]:
    """Freight and insurance contained in each commodity's imports,
    snapshotted as ``import_charges_USA`` (#1358).

    Same sectors, dollar year and scaling as ``yimp_USA``. The goods import
    rows are valued c.i.f. (``MCIF`` is Census c.i.f. value conditioned to
    BEA's c.i.f. summary Supply column), so each holds its own freight and
    insurance. Each sector's charge is Census freight and insurance over c.i.f.
    value, times the balanced Supply ``MCIF``, as a share of ``MCIF + MDTY``,
    times the snapshot's own import row ``Aimp @ q + yimp``. Zero on services.
    Nowcast tables only.
    """
    from bedrock.extract.iot.nowcast_mut_storage import (  # noqa: PLC0415
        load_nowcast_detail_supply_bridge_usa,
    )
    from bedrock.transform.eeio.import_duty import (  # noqa: PLC0415
        allocate_import_charges,
        charge_share_by_sector,
        check_charges_against_census,
    )
    from bedrock.transform.eeio.usa_expansion import (  # noqa: PLC0415
        commodity_corresp,
    )
    from bedrock.transform.trade.madj import (  # noqa: PLC0415
        import_charge_rate_by_detail,
        mapped_import_charges_and_cif,
    )
    from bedrock.utils.config.usa_config import get_usa_config  # noqa: PLC0415

    cfg = get_usa_config()
    if cfg.usa_detail_io_source != 'nowcast':
        raise NotImplementedError(
            'import_charges_USA needs nowcast tables; '
            f'usa_detail_io_source is {cfg.usa_detail_io_source!r}'
        )
    bridge = load_nowcast_detail_supply_bridge_usa()
    rate = import_charge_rate_by_detail(int(cfg.usa_base_io_data_year))
    share = charge_share_by_sector(
        bridge['MCIF'], bridge['MDTY'], rate, commodity_corresp()
    )
    aq = derive_Aq_usa()
    yimp = derive_ydom_and_yimp_usa().yimp
    imports = (aq.Aimp @ aq.scaled_q).add(yimp, fill_value=0.0)
    charges = allocate_import_charges(share, imports, derive_import_duty_usa())
    census, _cif = mapped_import_charges_and_cif(int(cfg.usa_base_io_data_year))
    check_charges_against_census(float(charges.sum()), float(census.sum()))
    charges.index.name = 'sector'
    charges.name = None
    return charges


@functools.cache
def derive_Aq_usa() -> SingleRegionAqMatrixSet:
    """Year-scaled and inflated A matrices and q (model_base_year USD).

    With ``implement_electricity_reaggregation``, this is the published 405
    collapse, matching Excel/SEF and snapshot parquets.
    """
    if _reaggregation_published():
        return derive_Aq_reaggregated()
    return derive_Aq_scaled()


@functools.cache
def derive_C_usa() -> pd.DataFrame:
    """Trivial `(1, |GHG|)` row-summer for cornerstone B (already in CO2e).

    KNOWN DIVERGENCE FROM USEEIOR: bedrock B is in `kgCO2e/USD` while
    useeior B is in physical `kg gas/USD`. See
    `bedrock.utils.emissions.characterization` for the resolution path.
    """
    return build_ghg_characterization_matrix(list(GHG))


@functools.cache
def derive_D_usa() -> pd.DataFrame:
    """Direct impact per commodity = `C @ B` -- here equivalent to `B.sum(axis=0)`.

    KNOWN DIVERGENCE FROM USEEIOR: bedrock's D is structurally a single
    `Greenhouse Gases` indicator over commodities because bedrock's B is
    already CO2e. See `bedrock.utils.emissions.characterization`.
    """
    D = derive_C_usa() @ derive_B_usa()
    D.columns.name = 'sector'
    return D


@functools.cache
def _ceda_us_files(year: int, version: str) -> CedaFiles:
    """One ceda build's files, checked against this model's metadata (#1365).

    ``year`` is the model year and ``version`` the ceda git sha in the file
    names. The files are checked against the active config's snapshot, so
    ``year`` must be its ``model_base_year``.
    """
    from bedrock.transform.eeio.import_emission_factors import (  # noqa: PLC0415
        accepted_snapshot_keys,
        check_metadata,
        load_import_emission_factor_files,
    )
    from bedrock.utils.config.usa_config import (  # noqa: PLC0415
        CANONICAL_USA_CONFIG,
        get_usa_config,
    )
    from bedrock.utils.snapshots.loader import current_snapshot_key  # noqa: PLC0415
    from bedrock.utils.snapshots.releases import (  # noqa: PLC0415
        ef_dollar_year_for_snapshot,
    )

    cfg = get_usa_config()
    if year != cfg.model_base_year:
        raise ValueError(
            f'ceda US files for {year} need a config with model_base_year {year}, '
            f'not {cfg.model_base_year}'
        )
    key = current_snapshot_key()
    files = load_import_emission_factor_files(year, version)
    check_metadata(
        files.metadata,
        version=version,
        snapshot_keys=accepted_snapshot_keys(
            key, CANONICAL_USA_CONFIG, year, ef_dollar_year_for_snapshot(key)
        ),
        gwp_basis=cfg.ipcc_ar_version,
        year=year,
    )
    return files


@functools.cache
def _ceda_snapshot(name: str, year: int, version: str) -> pd.DataFrame:
    """A table from the bedrock snapshot ceda's files were built on.

    The key is the files' ``bedrock_snapshot_key``, which ``_ceda_us_files``
    has checked, so labels and ``A_margin`` match what ceda read, without
    running the Make/Use and waste builds.
    """
    from bedrock.utils.snapshots.loader import load_snapshot  # noqa: PLC0415
    from bedrock.utils.snapshots.names import SnapshotName  # noqa: PLC0415

    key = _ceda_us_files(year, version).metadata['bedrock_snapshot_key']
    return load_snapshot(ta.cast(SnapshotName, name), key=key)


def derive_ceda_A_margin_usa(year: int, version: str) -> pd.DataFrame:
    """``A_margin`` from the snapshot ceda's files were built on."""
    return _ceda_snapshot('A_margin', year, version)


def derive_ceda_B_usa(year: int, version: str) -> pd.DataFrame:
    """``B_USA`` from the snapshot ceda's files were built on.

    ceda's US ``B`` is this plus US operators' international air and water CO2.
    """
    return _ceda_snapshot('B_USA', year, version)


@functools.cache
def derive_ceda_us_matrices_usa(year: int, version: str) -> CedaUSMatrices:
    """ceda's US ``A_imp``, ``A_dom`` and ``B`` (#1365).

    They replace ``Aimp_USA``, ``Adom_USA`` and ``B_USA`` when imports carry
    foreign emissions, with the rows and columns of the snapshot's ``B_USA``.
    """
    from bedrock.transform.eeio.import_emission_factors import (  # noqa: PLC0415
        build_us_matrices,
    )

    return build_us_matrices(
        _ceda_us_files(year, version).matrices, _ceda_snapshot('B_USA', year, version)
    )


@functools.cache
def derive_M_m_usa(year: int, version: str) -> ImportEmissionFactors:
    """ceda's import emission factors ``M_m`` and ``M_m_fd`` (#1365).

    Gas x commodity, kg CO2e per dollar of US imports at the port, with the
    rows and columns of the snapshot's ``B_USA``.
    """
    from bedrock.transform.eeio.footprint import compute_M_d  # noqa: PLC0415
    from bedrock.transform.eeio.import_emission_factors import (  # noqa: PLC0415
        build_import_emission_factors,
    )

    def domestic() -> pd.DataFrame:
        us = derive_ceda_us_matrices_usa(year, version)
        return compute_M_d(B=us.B, A_d=us.A_dom)

    return build_import_emission_factors(
        _ceda_us_files(year, version).table,
        year=year,
        like=_ceda_snapshot('B_USA', year, version),
        domestic=domestic,
    )


@functools.cache
def derive_M_with_imports_usa(year: int, version: str) -> pd.DataFrame:
    """US ``M = M_d + M_mi`` with imports at their foreign emissions (#1365).

    ``footprint.compute_M_with_imports`` on ceda's US matrices, checked against
    ceda's own US ``M`` to ``REBUILD_ATOL``. Not yet published (#1366).
    """
    from bedrock.transform.eeio.footprint import (  # noqa: PLC0415
        compute_M_with_imports,
    )
    from bedrock.transform.eeio.import_emission_factors import (  # noqa: PLC0415
        check_M_against_reference,
    )

    us = derive_ceda_us_matrices_usa(year, version)
    M = compute_M_with_imports(
        B=us.B, M_m=derive_M_m_usa(year, version).M_m, A_m=us.A_imp, A_d=us.A_dom
    )
    check_M_against_reference(M, _ceda_us_files(year, version).reference)
    return M


@functools.cache
def derive_ceda_us_final_demand_usa(year: int, version: str) -> CedaUSFinalDemand:
    """ceda's US ``y_c`` (domestic and imported) and ``y_nab`` (#1365).

    They go with ceda's US A, with the columns of the snapshot's ``B_USA``.
    """
    from bedrock.transform.eeio.import_emission_factors import (  # noqa: PLC0415
        build_us_final_demand,
    )

    files = _ceda_us_files(year, version)
    return build_us_final_demand(
        files.final_demand, files.metadata, _ceda_snapshot('B_USA', year, version)
    )


@functools.cache
def derive_footprint_parts_usa(year: int, version: str) -> FootprintParts:
    """The three parts of the US footprint, gas x commodity consumed (#1365).

    EPA 600/R-23/319 equations 7-9, without household direct emissions, on
    ceda's US matrices, factors and final demand. See ``footprint.py``.
    """
    from bedrock.transform.eeio.footprint import (  # noqa: PLC0415
        compute_footprint_parts,
        compute_M_d,
        compute_M_mi,
    )
    from bedrock.transform.eeio.import_emission_factors import (  # noqa: PLC0415
        ImportEmissionFactorError,
    )

    factors = derive_M_m_usa(year, version)
    if factors.M_m_fd is None:
        raise ImportEmissionFactorError('the footprint needs final-use factors')
    us = derive_ceda_us_matrices_usa(year, version)
    y = derive_ceda_us_final_demand_usa(year, version)
    return compute_footprint_parts(
        M_d=compute_M_d(B=us.B, A_d=us.A_dom),
        M_mi=compute_M_mi(M_m=factors.M_m, A_m=us.A_imp, A_d=us.A_dom),
        M_m_fd=factors.M_m_fd,
        y_d=y.y_c_d,
        y_m=y.y_c_m,
    )


@functools.cache
def derive_ceda_import_shares_usa(year: int, version: str) -> pd.DataFrame:
    """Where US imports come from: ceda's values and shares by commodity, country
    and use (intermediate, final, total). Long table, checked (#1365)."""
    from bedrock.transform.eeio.import_emission_factors import (  # noqa: PLC0415
        build_import_shares,
    )

    return build_import_shares(
        _ceda_us_files(year, version).import_shares,
        year=year,
        like=_ceda_snapshot('B_USA', year, version),
    )


@functools.cache
def derive_consumption_footprint_usa(year: int, version: str) -> pd.Series[float]:
    """US consumption footprint by gas, kg CO2e, before household direct (#1365).

    Equation 10 over ``derive_footprint_parts_usa``, checked against ceda's
    footprint to ``FOOTPRINT_RTOL``. Household direct emissions (``h_h``,
    equation 6) are added in #1367. Not yet published.
    """
    from bedrock.transform.eeio.footprint import (  # noqa: PLC0415
        compute_consumption_footprint,
    )
    from bedrock.transform.eeio.import_emission_factors import (  # noqa: PLC0415
        check_footprint_against_reference,
    )

    footprint = compute_consumption_footprint(derive_footprint_parts_usa(year, version))
    check_footprint_against_reference(
        footprint, _ceda_us_files(year, version).reference
    )
    return footprint


def derive_household_direct_emissions_usa() -> pd.Series[float]:
    """US households' direct emissions by gas, kg CO2e (``h_h``, equation 6).

    From the ``F01000`` column of the GHG FBS, with the gas rows of ``B``
    (:data:`GHG`, in ``B``'s alphabetical order). Gases households don't emit
    are zero; any other gas raises. Cached per USA config.
    """
    from bedrock.utils.config.usa_config import get_usa_config  # noqa: PLC0415

    return _derive_household_direct_emissions_usa_for_config(
        get_usa_config().model_dump_json()
    )


@functools.cache
def _derive_household_direct_emissions_usa_for_config(
    config_json: str,
) -> pd.Series[float]:
    """``derive_household_direct_emissions_usa`` for ``config_json``.

    ``config_json`` is only the cache key; the loader reads the live config.
    """
    del config_json
    from bedrock.transform.allocation.derived import (  # noqa: PLC0415
        load_household_direct_emissions,
    )
    from bedrock.transform.eeio.footprint import (  # noqa: PLC0415
        compute_household_direct,
    )

    e_h = load_household_direct_emissions()
    gases = pd.Index(sorted(GHG), name='Flowable')
    extra = sorted(set(e_h.index) - set(gases))
    if extra:
        raise ValueError(f'household emissions have gases outside B: {extra}')
    h_h = compute_household_direct(e_h=e_h.reindex(gases, fill_value=0.0))
    h_h.index.name = gases.name
    return h_h


@functools.cache
def derive_consumption_based_emissions_usa(year: int, version: str) -> pd.Series[float]:
    """US consumption-based emissions by gas, kg CO2e (equation 10, #1367).

    ceda's checked footprint plus households' direct emissions. Not yet
    published.
    """
    from bedrock.transform.eeio.footprint import (  # noqa: PLC0415
        compute_consumption_footprint,
    )

    # Raises unless the footprint without households matches ceda's.
    derive_consumption_footprint_usa(year, version)
    return compute_consumption_footprint(
        derive_footprint_parts_usa(year, version),
        derive_household_direct_emissions_usa(),
    )
