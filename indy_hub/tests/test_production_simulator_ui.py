# Standard Library
from pathlib import Path

# Django
from django.template.loader import render_to_string
from django.test import SimpleTestCase

TEMPLATES = Path(__file__).resolve().parent.parent / "templates" / "indy_hub"
STATIC = Path(__file__).resolve().parent.parent / "static" / "indy_hub"

CRAFT_TEMPLATE = TEMPLATES / "industry" / "Craft_BP_v2.html"
CRAFT_JS = STATIC / "js" / "craft_bp.js"


class PageHeaderBackControlTests(SimpleTestCase):
    """The shared header renders Back only when a caller asks for it."""

    def test_back_control_renders_when_back_url_supplied(self):
        html = render_to_string(
            "indy_hub/partials/page_header.html",
            {"title": "Widget", "back_url": "/somewhere/"},
        )
        self.assertIn("/somewhere/", html)
        self.assertIn("fa-arrow-left", html)

    def test_back_control_absent_without_back_url(self):
        html = render_to_string(
            "indy_hub/partials/page_header.html",
            {"title": "Widget", "header_controls": "<button>Save</button>"},
        )
        self.assertNotIn("fa-arrow-left", html)
        self.assertIn("Save", html)


class CraftTemplateStructureTests(SimpleTestCase):
    """Source-level guards.

    The project has no browser test harness, so these pin the specific
    regressions rather than the rendered output.
    """

    def setUp(self) -> None:
        self.template = CRAFT_TEMPLATE.read_text(encoding="utf-8")
        self.script = CRAFT_JS.read_text(encoding="utf-8")

    def test_header_include_is_context_isolated(self):
        # Without `only` the view's back_url leaks into the shared partial and
        # renders a Back button next to Save/Load.
        include_line = next(
            line
            for line in self.template.splitlines()
            if "partials/page_header.html" in line
        )
        self.assertIn(" only ", f"{include_line} ")

    def test_stat_counters_explain_themselves(self):
        self.assertIn("craft-stat-help", self.template)
        self.assertIn(
            "Distinct items you need to buy or produce, not the total quantity.",
            self.template,
        )
        self.assertIn(
            "Blueprints this plan needs, including sub-components you chose to produce.",
            self.template,
        )

    def test_material_count_is_not_scraped_from_replaced_dom(self):
        # updateQuickStats() used to count .craft-item-row nodes that
        # updateMaterialsTabFromState() had already removed, so the card
        # permanently showed '-'.
        self.assertNotIn(
            "document.querySelectorAll('.craft-item-row').length", self.template
        )
        self.assertIn("totalMaterialsCount", self.script)

    def test_material_groups_render_as_collapsible_cards(self):
        # The Expand/Collapse all controls target .craft-group-card and the CSS
        # hides .craft-group-items, so the rendered cards must carry both.
        self.assertIn("craft-group-card card shadow-sm mb-4", self.script)
        self.assertIn("craft-group-items card-body p-0", self.script)

    def test_usage_summary_is_not_duplicated_in_the_group_header(self):
        # The per-row "Needed for" column already states this relationship.
        self.assertNotIn("fa-gears me-1", self.script)

    def test_how_to_states_which_values_are_estimates(self):
        self.assertIn('id="howto-estimates"', self.template)
        for fragment in (
            "Capital prices",
            "Industry fees and taxes",
            "Shipping quotes",
            "Schedule times",
        ):
            self.assertIn(fragment, self.template)

    def test_how_to_explains_optimize_objective_and_derivation(self):
        self.assertIn("What Optimize does", self.template)
        self.assertIn("working bottom-up from raw materials", self.template)

    def test_how_to_states_compute_order_of_operations(self):
        self.assertIn("Before you press Compute", self.template)
        self.assertIn("Pick exactly one material source.", self.template)


class PlannerTableStructureTests(SimpleTestCase):
    """Every planner row must have as many cells as the header has columns."""

    def setUp(self) -> None:
        self.template = CRAFT_TEMPLATE.read_text(encoding="utf-8")
        self.script = CRAFT_JS.read_text(encoding="utf-8")

    def _build_row_template(self) -> str:
        start = self.script.index("function buildFinancialRow(")
        end = self.script.index("function updateFinancialRow(")
        return self.script[start:end]

    def test_js_built_rows_have_a_buyback_cell(self) -> None:
        body = self._build_row_template()
        template_literal = body[body.index("row.innerHTML = `") : body.index("`;")]
        self.assertEqual(template_literal.count("<td"), 6)
        self.assertIn("craft-buyback-cell", template_literal)

    def test_js_built_rows_match_the_server_row_cell_count(self) -> None:
        # Server material row: count the <td> between the row open and close.
        start = self.template.index('<tr data-type-id="{{ mat.type_id }}">')
        end = self.template.index("</tr>", start)
        self.assertEqual(self.template[start:end].count("<td"), 6)

    def test_planner_table_has_buyback_header_and_cells(self) -> None:
        self.assertIn("col-buyback", self.template)
        self.assertIn("craft-buyback-cell", self.template)
        self.assertIn("craft-buyback-slot", self.template)

    def test_unreachable_margin_colour_rules_are_gone(self) -> None:
        css = (STATIC / "css" / "craft_bp.css").read_text(encoding="utf-8")
        # Nothing ever added these classes; the only positive/negative toggles
        # in the JS target .hero-kpi.
        self.assertNotIn(".item-margin.positive", css)
        self.assertNotIn(".item-margin.negative", css)


class ShoppingListPresentationTests(SimpleTestCase):
    def setUp(self) -> None:
        self.template = CRAFT_TEMPLATE.read_text(encoding="utf-8")
        self.script = CRAFT_JS.read_text(encoding="utf-8")

    def test_items_needed_badge_exists_and_is_populated(self) -> None:
        self.assertIn('id="shoppingItemsNeededCount"', self.template)
        self.assertIn("shoppingItemsNeededCount", self.script)

    def test_quantity_columns_carry_icons_and_classes_not_colour_alone(self) -> None:
        for token in (
            "craft-needed-qty",
            "craft-owned-qty",
            "craft-buy-qty",
            "craft-surplus-qty",
            "fa-cart-plus",
        ):
            self.assertIn(token, self.script)

    def test_clipboard_still_reads_the_buy_quantity_by_attribute(self) -> None:
        # Guards the blocker-pass fix against the row markup changing again.
        self.assertIn("row.querySelector('[data-qty-buy]')", self.template)


class DerivedPriceEstimateTests(SimpleTestCase):
    def setUp(self) -> None:
        self.script = CRAFT_JS.read_text(encoding="utf-8")
        self.api = (STATIC / "js" / "craft_bp_simulation_api.js").read_text(
            encoding="utf-8"
        )

    def test_estimate_tier_sits_below_market_and_never_above_real(self) -> None:
        start = self.api.index("function getPrice(")
        end = self.api.index("function setPrice(")
        get_price = self.api[start:end]
        # In the 'buy' branch, real must be consulted before fuzzwork, and
        # fuzzwork before the derived estimate.
        buy = get_price[get_price.index("preference === 'buy'") :]
        buy = buy[: buy.index("preference === 'sale'")]
        self.assertLess(buy.index("record.real"), buy.index("record.fuzzwork"))
        self.assertLess(buy.index("record.fuzzwork"), buy.index("record.estimate"))

    def test_derived_estimates_are_marked_in_the_ui(self) -> None:
        self.assertIn("applyDerivedEstimateMarker", self.script)
        self.assertIn("craft-price-derived-estimate", self.script)
        self.assertIn("No market price for this item", self.script)


class ShippingSectionTests(SimpleTestCase):
    def setUp(self) -> None:
        self.template = CRAFT_TEMPLATE.read_text(encoding="utf-8")

    def test_route_selector_lives_in_the_shipping_section(self) -> None:
        shipping_start = self.template.index('<i class="fas fa-truck text-info"></i>')
        shipping_end = self.template.index("</section>", shipping_start)
        section = self.template[shipping_start:shipping_end]
        self.assertIn('id="importFeesRouteSelect"', section)
        self.assertIn('id="shippingFeeBreakdownSection"', section)

    def test_shipping_cost_row_stays_in_the_planner_table(self) -> None:
        # It is the DOM insert anchor for every JS-built row, a cost row in
        # recalcFinancials, and is special-cased by the price-input delegation.
        body_start = self.template.index('id="financialItemsBody"')
        body_end = self.template.index("</tbody>", body_start)
        self.assertIn('id="shippingCostRow"', self.template[body_start:body_end])


class BuyTabTaxDefaultTests(SimpleTestCase):
    def setUp(self) -> None:
        self.script = CRAFT_JS.read_text(encoding="utf-8")
        self.view = (
            Path(__file__).resolve().parent.parent / "views" / "industry.py"
        ).read_text(encoding="utf-8")

    def test_industry_fees_default_on(self) -> None:
        block = self.view[self.view.index("industry_fee_config = {") :][:400]
        self.assertIn('request.GET.get("industry_fee_enabled", "1")', block)
        self.assertIn("default=True", block)

    def test_buy_tab_loads_fees_without_forcing(self) -> None:
        start = self.script.index("const buyTabButton")
        block = self.script[start : start + 400]
        self.assertIn("ensureIndustryFeeEstimateUpToDate()", block)
        # force:true would bypass the in-flight dedupe, the current-signature
        # short-circuit and the error retry throttle.
        self.assertNotIn("force: true", block)


class RunOptimizedRetiredTests(SimpleTestCase):
    """Run optimized was removed; Plan's Optimize is the single optimizer."""

    def test_markup_and_code_are_gone(self):
        template = CRAFT_TEMPLATE.read_text(encoding="utf-8")
        script = CRAFT_JS.read_text(encoding="utf-8")
        for marker in (
            "run-optimized-pane",
            'data-tab-name="run_optimized"',
            "runOptimizedChart",
        ):
            self.assertNotIn(marker, template)
        for marker in (
            "initializeRunOptimizedTab",
            "findOptimalRuns",
            "CRAFT_RUN_OPTIMIZED_STATE",
            "runOptimized:",
        ):
            self.assertNotIn(marker, script)

    def test_how_to_documents_the_decision(self):
        template = CRAFT_TEMPLATE.read_text(encoding="utf-8")
        self.assertIn("Optimize on the Plan tab is the single optimizer", template)
        self.assertIn("Run count is your decision.", template)

    def test_optimizer_does_not_credit_surplus_against_cost(self):
        script = CRAFT_JS.read_text(encoding="utf-8")
        self.assertNotIn("inputsCost - credit", script)
        self.assertNotIn("inputsCost - surplusCredit", script)


class RunOptimizedStateMigrationTests(SimpleTestCase):
    def test_old_snapshot_on_run_optimized_opens_on_plan(self):
        # AA Example App
        from indy_hub.services.production_simulation_state import (
            STATE_SCHEMA_VERSION,
            migrate_ui_state,
        )

        state = migrate_ui_state(
            {
                "schemaVersion": 2,
                "craftMainTab": "run_optimized",
                "runOptimized": {"bestLabel": "Best up to 100"},
                "buildPlannerSlots": {"9001": 4},
            }
        )

        self.assertEqual(state["craftMainTab"], "plan")
        self.assertNotIn("runOptimized", state)
        self.assertEqual(state["buildPlannerSlots"], {"9001": 4})
        self.assertEqual(state["schemaVersion"], STATE_SCHEMA_VERSION)

    def test_valid_tab_is_kept(self):
        # AA Example App
        from indy_hub.services.production_simulation_state import (
            migrate_ui_state,
        )

        self.assertEqual(
            migrate_ui_state({"craftMainTab": "build"})["craftMainTab"], "build"
        )

    def test_retired_tab_is_not_a_valid_preference(self):
        # AA Example App
        from indy_hub.services.production_simulation_state import (
            normalize_preference_state,
        )

        self.assertEqual(normalize_preference_state({"activeTab": "run_optimized"}), {})


class PageLoadingOverlayTests(SimpleTestCase):
    """Loading spinner overlay tests for slow server round-trips."""

    def test_shared_overlay_template_renders_dialog_and_spinner(self) -> None:
        html = render_to_string("indy_hub/includes/page_loading_overlay.html")
        self.assertIn('id="mePageLoadingOverlay"', html)
        self.assertIn("spinner-border", html)
        self.assertIn("data-me-loading-title", html)
        self.assertIn("data-me-loading-detail", html)
        self.assertIn("material_exchange_loading.js", html)

    def test_base_template_includes_loading_overlay_and_css(self) -> None:
        base_template = (TEMPLATES / "base.html").read_text(encoding="utf-8")
        self.assertIn(
            '{% include "indy_hub/includes/page_loading_overlay.html" %}', base_template
        )
        self.assertIn("material_exchange_loading.css", base_template)
        # Dropdown navigation links must have data-indy-loading
        self.assertIn(
            "data-indy-loading=\"{% trans 'Loading Blueprints' %}\"", base_template
        )
        self.assertIn(
            "data-indy-loading=\"{% trans 'Loading Industry Jobs' %}\"", base_template
        )
        self.assertIn(
            "data-indy-loading=\"{% trans 'Loading Production Simulations' %}\"",
            base_template,
        )

    def test_loading_script_handles_indy_loading_triggers(self) -> None:
        script = (STATIC / "js" / "material_exchange_loading.js").read_text(
            encoding="utf-8"
        )
        self.assertIn("[data-indy-loading]", script)
        self.assertIn("mePageLoadingOverlay", script)
        self.assertIn("showOverlay", script)
        self.assertIn("hideOverlay", script)


class SimulationLoadingTests(SimpleTestCase):
    """Verify that simulation creation and listing buttons carry loading attributes."""

    def test_production_simulations_list_has_loading_on_new_simulation(self) -> None:
        template = (
            TEMPLATES / "industry" / "production_simulations_list.html"
        ).read_text(encoding="utf-8")
        self.assertIn(
            "data-indy-loading=\"{% trans 'Loading Blueprints' %}\"", template
        )
        self.assertIn("New Simulation", template)
        self.assertIn("Create Your First Simulation", template)

    def test_production_simulations_compact_has_loading_on_new_simulation(self) -> None:
        template = (TEMPLATES / "industry" / "production_simulations.html").read_text(
            encoding="utf-8"
        )
        self.assertIn(
            "data-indy-loading=\"{% trans 'Loading Blueprints' %}\"", template
        )
        self.assertIn("New simulation", template)

    def test_all_bp_list_has_loading_on_views_and_filters(self) -> None:
        template = (TEMPLATES / "blueprints" / "All_BP_list.html").read_text(
            encoding="utf-8"
        )
        self.assertIn("data-indy-loading", template)
        self.assertIn("View Craft", template)


class CraftAssetRefreshReactiveUITests(SimpleTestCase):
    """Verify that Craft_BP_v2.html contains reactive UI status elements and polling lifecycle handlers."""

    def setUp(self) -> None:
        self.template = CRAFT_TEMPLATE.read_text(encoding="utf-8")
        self.script = CRAFT_JS.read_text(encoding="utf-8")

    def test_materials_source_has_task_status_badge(self) -> None:
        self.assertIn('id="materialsSourceTaskStatus"', self.template)
        self.assertIn('id="refreshMaterialsSourceBtn"', self.template)
        self.assertIn('id="queueMaterialsSourceRefreshBtn"', self.template)

    def test_template_contains_reactive_task_lifecycle_states(self) -> None:
        self.assertIn("waiting for task", self.template)
        self.assertIn("task running", self.template)
        self.assertIn("update complete", self.template)
        self.assertIn("pollAssetRefreshStatus", self.template)
        self.assertIn("renderLocationOptions", self.template)

    def test_designated_bay_revalidation_exposed_and_wired(self) -> None:
        self.assertIn("window.revalidateMaterialsSourceBay", self.template)
        self.assertIn("revalidateDesignatedBay", self.template)
        self.assertIn("window.revalidateMaterialsSourceBay", self.script)
        self.assertIn("buyTabButton.addEventListener('shown.bs.tab'", self.script)
        self.assertIn(
            "computeButton.addEventListener('click', async () =>", self.script
        )


class CraftBuybackAndMaterialExchangeBuyTests(SimpleTestCase):
    """Verify buyback indicators and prefilled Material Exchange buy navigation."""

    def setUp(self) -> None:
        self.template = CRAFT_TEMPLATE.read_text(encoding="utf-8")
        self.script = CRAFT_JS.read_text(encoding="utf-8")
        self.buy_template = (TEMPLATES / "material_exchange" / "buy.html").read_text(
            encoding="utf-8"
        )

    def test_shopping_list_has_material_exchange_buy_button(self) -> None:
        self.assertIn('id="buyMaterialExchangeBtn"', self.template)
        self.assertIn("Buy on Material Exchange", self.template)
        self.assertIn("buyShoppingListInMaterialExchange", self.template)

    def test_planner_and_needed_rows_contain_buyback_slots(self) -> None:
        self.assertIn("craft-buyback-slot", self.template)
        self.assertIn("craft-buyback-slot", self.script)
        self.assertIn("Not currently stocked in Material Exchange", self.template)
        self.assertIn("Not currently stocked in Material Exchange", self.script)

    def test_craft_js_decorates_buyback_column_with_text_and_checkboxes(self) -> None:
        self.assertIn("craft-buyback-order-check", self.script)
        self.assertIn("decorateNeededRowsWithBuyback", self.script)
        self.assertIn("Stock available", self.script)
        self.assertIn("Add to order", self.script)
        self.assertIn("craft-buyback-tally", self.script)
        self.assertIn("updateBuybackRunningTallies", self.script)
        self.assertIn("Estimated Cost", self.script)
        self.assertIn("craft-buyback-options-container", self.script)

    def test_craft_buyback_sticky_bar_and_refine_rate_controls_present(self) -> None:
        self.assertIn('id="buyRefineRate"', self.template)
        self.assertIn('id="craftBuybackStickyBar"', self.template)
        self.assertIn('id="stickyBuybackTotalCost"', self.template)
        self.assertIn('id="clearBuybackSelectionBtn"', self.template)
        self.assertIn('id="createBuybackOrderStickyBtn"', self.template)
        self.assertIn("getRefineRateValue", self.script)
        self.assertIn("setRefineRateValue", self.script)
        self.assertIn(
            "craft-buyback-sticky-bar",
            (STATIC / "css" / "craft_bp.css").read_text(encoding="utf-8"),
        )

    def test_craft_template_disables_buyback_buttons_by_default(self) -> None:
        self.assertIn(
            'id="createBuybackOrderBtn" class="btn btn-sm btn-success w-100 fw-semibold disabled" disabled',
            self.template,
        )
        self.assertIn(
            'id="createNeededBuybackOrderBtn" class="btn btn-sm btn-success w-100 fw-semibold disabled" disabled',
            self.template,
        )

    def test_craft_js_hides_buyback_button_and_shows_em_dash_when_owned_enough(
        self,
    ) -> None:
        self.assertIn("isCraftRowCoveredByOwned", self.script)
        self.assertIn("craft-buyback-owned-dash", self.script)
        self.assertIn("Available in buyback, but you already own enough", self.script)

    def test_craft_js_renders_ore_suggestions_on_mineral_rows(self) -> None:
        self.assertIn("craft-buyback-ore-option", self.script)
        self.assertIn("oreSuggestions", self.script)
        self.assertIn("!isFullStock && oreSuggestions.length > 0", self.script)
        self.assertIn("Stock available", self.script)
        self.assertIn("yields", self.script)
        self.assertIn("Add ore to order", self.script)
        self.assertIn("data-target-mineral-id", self.script)
        self.assertIn("data-mineral-yields", self.script)
        self.assertIn("craft-buyback-check-all-btn", self.script)
        self.assertIn("craft-buyback-uncheck-all-btn", self.script)
        self.assertIn("craft-buyback-ores-toolbar", self.script)
        self.assertIn("syncBuybackOreVisibilityAndExclusivity", self.script)
        self.assertIn("Surplus", self.script)

    def test_craft_js_commits_buyback_orders_to_real_prices_and_updates_downstream(
        self,
    ) -> None:
        self.assertIn("commitBuybackPurchasesFromChecks", self.script)
        self.assertIn("applyCommittedBuybackToSimulation", self.script)
        self.assertIn("applyCommittedBuybackNoteToRow", self.script)
        self.assertIn("bought from buyback", self.script)
        self.assertIn("estimated cost left", self.script)
        self.assertIn("Fulfilled from buyback", self.script)
        self.assertIn("MINERAL_NAMES", self.script)
        self.assertIn("committedBuyback", self.script)

    def test_material_exchange_buy_page_supports_prefill_and_multi_location_stock(
        self,
    ) -> None:
        self.assertIn("applyPrefillItems", self.buy_template)
        self.assertIn("indyHubMaterialExchangeBuyPrefill", self.buy_template)
        self.assertIn("persistCurrentCartToStorage", self.buy_template)
        self.assertIn("pre-selected", self.buy_template)
        self.assertIn("getAvailableLocationsForType", self.buy_template)
        self.assertIn("data-location-label", self.buy_template)
        self.assertIn("available at", self.buy_template)
        self.assertIn("stock-refresh-overlay", self.buy_template)
        self.assertIn("invoice-qty-control", self.buy_template)
        self.assertIn("invoice-qty-input", self.buy_template)
        self.assertIn("cartStockWarning", self.buy_template)

    def test_purchase_planner_csv_export_includes_inputs_and_headers(self) -> None:
        self.assertIn('id="purchasePlannerTable"', self.template)
        self.assertIn("exportTableToCSV('#purchasePlannerTable'", self.template)
        self.assertIn("cell.querySelector('input, select, textarea')", self.template)

    def test_designated_bay_materials_source_and_container_preservation(self) -> None:
        self.assertIn("preferredCharacter", self.template)
        self.assertIn("preferredLocation", self.template)
        self.assertIn("preferredContainer", self.template)
        self.assertIn("applyPreferredLocationSelection", self.template)
        self.assertIn("renderContainerOptions", self.template)
        self.assertIn("materialsSourceCharacterId", self.script)
        self.assertIn("materialsSourceContainerId", self.script)
        self.assertIn("sourceLoaded", self.script)


class OwnedBpcPreselectionTests(SimpleTestCase):
    """Verify that owned BPCs are pre-selected on simulation load and preset activation."""

    def setUp(self) -> None:
        self.template = CRAFT_TEMPLATE.read_text(encoding="utf-8")
        self.script = CRAFT_JS.read_text(encoding="utf-8")
        self.inline_script = (STATIC / "js" / "craft_bp_inline.js").read_text(
            encoding="utf-8"
        )

    def test_owned_bpcs_are_checked_by_default_in_config_tab(self) -> None:
        self.assertIn(
            "{% if bc.user_owns %}checked{% endif %}",
            self.template,
        )
        self.assertIn(
            '{% if bc.user_owns and bc.is_copy %}data-owned-bpc="true"{% endif %}',
            self.template,
        )

    def test_preset_owned_efficiency_checks_owned_bpcs(self) -> None:
        self.assertIn("bp.is_owned && bp.is_copy", self.template)
        self.assertIn("presetOwnedBtn", self.template)

    def test_sync_configure_visibility_preselects_planned_component_owned_bpcs(
        self,
    ) -> None:
        self.assertIn("syncConfigureVisibilityWithPlan", self.script)
        self.assertIn("isOwned", self.script)
        self.assertIn("isPlannedForProduction", self.script)
        self.assertIn("useInput.checked = true", self.script)
        self.assertIn("syncConfigureVisibilityWithPlan", self.inline_script)


class CompressedOreConversionModalUITests(SimpleTestCase):
    """Verify that the mineral-to-ore modal and script contain optimization strategy, logistics, and tax controls."""

    def setUp(self) -> None:
        self.template = CRAFT_TEMPLATE.read_text(encoding="utf-8")
        self.script = CRAFT_JS.read_text(encoding="utf-8")

    def test_modal_contains_strategy_tax_and_byproduct_controls(self) -> None:
        self.assertIn('id="oreOptimizationStrategy"', self.template)
        self.assertIn('id="oreFacilityTax"', self.template)
        self.assertIn('id="oreReclaimByproducts"', self.template)
        self.assertIn('id="oreReprocessorSelect"', self.template)
        self.assertIn('id="reprocessorFeeRow"', self.template)
        self.assertIn('id="buyReprocessorSelect"', self.template)
        self.assertIn('id="buyReprocessorFeeBadge"', self.template)
        self.assertIn('id="rawMineralsVolume"', self.template)
        self.assertIn('id="compressedOreVolume"', self.template)
        self.assertIn('id="volumeSaved"', self.template)
        self.assertIn('id="logisticsSavingsBadge"', self.template)
        self.assertIn('id="oresGrossCost"', self.template)
        self.assertIn('id="facilityTaxAmount"', self.template)
        self.assertIn('id="netEffectiveCost"', self.template)

    def test_script_submits_and_renders_logistics_and_taxes(self) -> None:
        self.assertIn("oreOptimizationStrategy", self.script)
        self.assertIn("oreFacilityTax", self.script)
        self.assertIn("oreReclaimByproducts", self.script)
        self.assertIn("CRAFT_REPROCESSOR_STATE", self.script)
        self.assertIn("fetchReprocessorProfiles", self.script)
        self.assertIn("setReprocessorProfileSelection", self.script)
        self.assertIn("reprocessorFeeRow", self.script)
        self.assertIn("rawMineralsVolume", self.script)
        self.assertIn("compressedOreVolume", self.script)
        self.assertIn("volumeSaved", self.script)
        self.assertIn("oresGrossCost", self.script)
        self.assertIn("netEffectiveCost", self.script)


class ProductBasketUITests(SimpleTestCase):
    """Verify that multi-product basket UI controls, scripts, and list templates are present."""

    def setUp(self) -> None:
        self.template = CRAFT_TEMPLATE.read_text(encoding="utf-8")
        self.script = CRAFT_JS.read_text(encoding="utf-8")
        self.list_template = (
            Path(__file__).resolve().parent.parent
            / "templates"
            / "indy_hub"
            / "industry"
            / "production_simulations_list.html"
        ).read_text(encoding="utf-8")

    def test_basket_toolbar_dom_elements_present(self) -> None:
        self.assertIn('id="productBasketCard"', self.template)
        self.assertIn('id="basketSearchInput"', self.template)
        self.assertIn('id="basketSearchResults"', self.template)
        self.assertIn('id="basketItemsContainer"', self.template)
        self.assertIn(
            'class="btn btn-outline-secondary basket-multiplier-btn"', self.template
        )
        self.assertIn('id="basketCountBadge"', self.template)
        self.assertIn('id="basketTotalRunsBadge"', self.template)

    def test_per_product_financial_breakdown_dom_elements_present(self) -> None:
        self.assertIn('id="perProductFinancialCard"', self.template)
        self.assertIn('id="perProductFinancialTable"', self.template)
        self.assertIn("Per-Product Profitability Breakdown", self.template)

    def test_craft_js_basket_methods_and_bootstrap_present(self) -> None:
        self.assertIn("function initBasketToolbar", self.script)
        self.assertIn("function getBasketProducts", self.script)
        self.assertIn("function setBasketProducts", self.script)
        self.assertIn("function addBasketProduct", self.script)
        self.assertIn("function removeBasketProduct", self.script)
        self.assertIn("function duplicateBasketProduct", self.script)
        self.assertIn("function updateBasketProductRuns", self.script)
        self.assertIn("function applyBasketBatchMultiplier", self.script)
        self.assertIn("function renderBasketItems", self.script)
        self.assertIn("function renderPerProductBreakdown", self.script)

        # Ensure initBasketToolbar is invoked on DOMContentLoaded startup
        self.assertIn("initBasketToolbar();", self.script)

    def test_production_simulations_list_renders_multiproduct_badges(self) -> None:
        self.assertIn("products", self.list_template)
        self.assertIn("total_runs_count", self.list_template)
        self.assertIn("?sim=", self.list_template)
