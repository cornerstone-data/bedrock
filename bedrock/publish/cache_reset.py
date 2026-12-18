"""Clear publish getters and upstream derive_* caches between configs."""

from __future__ import annotations

import sys
from collections.abc import Callable
from types import ModuleType

from bedrock.extract.iot.io_2017 import (
    load_2017_margins_after_redef_usa,
    load_2017_margins_before_redef_usa,
)
from bedrock.publish.model_objects import clear_publish_caches
from bedrock.transform.allocation.derived import (
    _load_E_by_gas_and_sector_for_config,
)
from bedrock.transform.allocation.emissions_source_E import (
    _tagged_export_fbs,
    derive_E_usa_emissions_sources,
    derive_E_usa_es_long,
)
from bedrock.transform.eeio.derived import (
    _derive_household_direct_emissions_usa_for_config,
    derive_Aq_usa,
    derive_B_usa,
    derive_C_usa,
    derive_D_usa,
    derive_y_for_national_accounting_balance_usa,
)
from bedrock.transform.eeio.sector_disagg_pipeline import (
    _clear_delivery_state_if_loaded,
    clear_waste_disagg_weights_cache,
    derive_disagg_io_bundle,
    derive_disagg_Ytot_with_trade,
    electricity_disaggregation_enabled,
    electricity_mixed_units_enabled,
    electricity_reaggregation_enabled,
    electricity_reallocation_enabled,
    sector_disagg_active,
)
from bedrock.transform.eeio.usa_matrices import (
    derive_A_margin,
    derive_Aq,
    derive_Aq_mixed_units,
    derive_Aq_reaggregated,
    derive_Aq_scaled,
    derive_B,
    derive_B_mixed_units,
    derive_B_reaggregated,
    derive_disagg_Ytot_reaggregated,
    derive_q,
    derive_U_set,
    derive_U_set_reaggregated,
    derive_U_with_negatives,
    derive_V,
    derive_V_reaggregated,
    derive_VA,
    derive_VA_reaggregated,
    derive_Vnorm_scrap_corrected,
    derive_x,
    derive_x_after_redefinition,
    derive_x_reaggregated,
    derive_y_nab,
    derive_y_nab_mixed_units,
    derive_y_nab_reaggregated,
    derive_Ytot_matrix_set,
)
from bedrock.transform.iot.derive_PRO_to_PUR_ratio import (
    derive_margin_sectors_usa_at_year,
    derive_margins_usa_at_year,
    derive_phi_usa_at_year,
    derive_phi_usa_panel,
    derive_phi_usa_panel_published,
)
from bedrock.transform.iot.derived_intermediate_and_value_added import (
    detail_gross_output_panel,
)
from bedrock.utils.economic.inflation_helpers_usa import (
    clear_usa_inflation_caches,
    derive_price_index_panel,
    get_price_index_ratio,
)

# Cached electricity helpers cleared only if their modules are already loaded.
# Never import electricity_disaggregation / electricity_end_use_mapping here —
# that would re-couple v0.3 / waste-only publish clears.
_ELECTRICITY_DISAGG_CACHED_ATTRS: tuple[str, ...] = (
    'get_eia_purchaser_allocation',
    'get_2017_eia_purchaser_allocation',
    '_derive_post_reallocation_checkpoint_for_disagg',
    'build_electricity_disagg_use_intersection_weights',
    'build_electricity_detail_GO_growth_ratios',
    'build_electricity_disagg_go_weights',
    'applied_utilities_summary_q_growth_ratio',
)

UPSTREAM_CACHED_DERIVES: list[Callable[..., object]] = [
    # GO panel reads config flags inside the cache (EC holds, AIES chain,
    # EIA rebase). Clear it with the rest so a mid-process config swap cannot
    # serve a panel built under a different flag set.
    detail_gross_output_panel,
    derive_B_usa,
    derive_C_usa,
    derive_D_usa,
    derive_Aq_usa,
    derive_y_for_national_accounting_balance_usa,
    _derive_household_direct_emissions_usa_for_config,
    _load_E_by_gas_and_sector_for_config,
    _tagged_export_fbs,
    derive_E_usa_emissions_sources,
    derive_E_usa_es_long,
    sector_disagg_active,
    electricity_reallocation_enabled,
    electricity_disaggregation_enabled,
    electricity_mixed_units_enabled,
    electricity_reaggregation_enabled,
    derive_disagg_io_bundle,
    derive_disagg_Ytot_with_trade,
    derive_V,
    derive_x,
    derive_x_after_redefinition,
    derive_q,
    derive_Vnorm_scrap_corrected,
    derive_U_with_negatives,
    derive_U_set,
    derive_Ytot_matrix_set,
    derive_VA,
    derive_Aq,
    derive_Aq_scaled,
    derive_Aq_mixed_units,
    derive_Aq_reaggregated,
    derive_A_margin,
    derive_B,
    derive_B_mixed_units,
    derive_B_reaggregated,
    derive_V_reaggregated,
    derive_U_set_reaggregated,
    derive_VA_reaggregated,
    derive_x_reaggregated,
    derive_disagg_Ytot_reaggregated,
    derive_y_nab,
    derive_y_nab_mixed_units,
    derive_y_nab_reaggregated,
    load_2017_margins_before_redef_usa,
    load_2017_margins_after_redef_usa,
    derive_margins_usa_at_year,
    derive_margin_sectors_usa_at_year,
    derive_phi_usa_at_year,
    derive_phi_usa_panel,
    derive_phi_usa_panel_published,
    derive_price_index_panel,
    get_price_index_ratio,
]


def _clear_cached_attrs(mod: ModuleType, names: tuple[str, ...]) -> None:
    for name in names:
        fn = getattr(mod, name, None)
        cache_clear = getattr(fn, 'cache_clear', None)
        if callable(cache_clear):
            cache_clear()


def _clear_electricity_caches_if_loaded() -> None:
    """Flush elec ``@cache``s only when those modules are already in ``sys.modules``.

    After a flag-on run, leftover caches must still clear when switching to v0.3;
    under a never-loaded v0.3 process, this is a no-op and never imports elec.
    """
    _clear_delivery_state_if_loaded()
    ed = sys.modules.get('bedrock.transform.eeio.electricity_disaggregation')
    if ed is not None:
        _clear_cached_attrs(ed, _ELECTRICITY_DISAGG_CACHED_ATTRS)
    gtd = sys.modules.get('bedrock.transform.eeio.electricity_gtd_allocation')
    if gtd is not None:
        _clear_cached_attrs(
            gtd,
            (
                'get_eia_purchaser_allocation',
                'get_2017_eia_purchaser_allocation',
                'mecs_purchased_kwh',
                '_mecs_purchased_kwh_cached',
            ),
        )
        clear_reanchored = getattr(gtd, 'clear_reanchored_electricity_q', None)
        if callable(clear_reanchored):
            clear_reanchored()
    eum = sys.modules.get('bedrock.transform.eeio.electricity_end_use_mapping')
    if eum is not None:
        # No @cache today; keep for future-proofing if helpers become cached.
        _clear_cached_attrs(
            eum,
            (
                'build_end_use_map',
                'electricity_end_use_retail_prices_cents_kwh',
            ),
        )
    cys = sys.modules.get('bedrock.transform.eeio.year_scaling')
    if cys is not None and hasattr(cys, 'clear_summary_year_scaled_aq'):
        cys.clear_summary_year_scaled_aq()
    egrid = sys.modules.get('bedrock.extract.disaggregation.egrid_generation')
    if egrid is not None:
        _clear_cached_attrs(
            egrid,
            (
                'eia_table_2_2_end_use_mwh',
                'eia_table_2_14_export_mwh',
                'eia_table_2_14_import_mwh',
                'eia_table_2_14_year_for_egrid_year',
                'eia_table_3_1_total_mwh',
                'egrid_mwh_for_io_year',
            ),
        )


def clear_all_publish_caches() -> None:
    clear_usa_inflation_caches()
    clear_waste_disagg_weights_cache()
    for fn in UPSTREAM_CACHED_DERIVES:
        if hasattr(fn, 'cache_clear'):
            fn.cache_clear()
    _clear_electricity_caches_if_loaded()
    clear_publish_caches()
