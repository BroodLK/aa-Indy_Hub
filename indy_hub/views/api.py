# API views and external services
"""
API views and external service integrations for the Indy Hub module.
These views handle API calls, external data fetching, and service integrations.
"""

# Standard Library
import json
from datetime import timedelta
from decimal import Decimal
from math import ceil
from urllib.parse import parse_qsl

# Django
from django.contrib.auth.decorators import login_required
from django.core.cache import cache
from django.db import IntegrityError, connection, models, transaction
from django.db.models import Max
from django.http import JsonResponse
from django.utils import timezone
from django.views.decorators.http import require_http_methods

# Alliance Auth
from allianceauth.services.hooks import get_extension_logger
from esi.models import Token

from ..decorators import indy_hub_access_required, indy_hub_permission_required

# Local
from ..models import (
    BlueprintEfficiency,
    CustomPrice,
    IndustryJob,
    IndustrySkillSnapshot,
    ProductionConfig,
    ProductionSimulation,
    ProductionSimulationPreference,
    ProductionSimulationProduct,
)
from ..services.craft_materials import (
    build_multi_product_materials_tree,
)
from ..services.esi_client import shared_client
from ..services.everef import (
    EVERefError,
    fetch_industry_cost,
    summarize_job_fees,
)
from ..services.industry_environment import resolve_craft_system_context
from ..services.industry_skill_snapshots import (
    build_slot_overview_rows,
    update_skill_snapshot,
)
from ..services.production_material_sources import (
    MAX_TYPE_FILTER,
    get_source_assets,
    list_asset_sources,
)
from ..services.production_price_estimates import capital_estimates_for_types
from ..services.production_simulation_state import (
    StateTooLargeError,
    migrate_ui_state,
    normalize_preference_state,
)
from ..services.public_contracts_store import (
    get_public_jita_bpc_offers,
    get_public_jita_contract_cache_meta,
    request_public_jita_contract_refresh,
)
from ..services.schedule_tracking import (
    normalize_planned_chunks,
    planned_window,
    reconcile_schedule_jobs,
    tracking_freshness,
)
from ..tasks.industry import (
    MANUAL_REFRESH_KIND_BLUEPRINTS,
    MANUAL_REFRESH_KIND_JOBS,
    request_manual_refresh,
)
from ..tasks.material_exchange import (
    me_sell_assets_esi_cooldown_key,
    refresh_material_exchange_sell_user_assets,
)
from ..utils.analytics import emit_view_analytics_event
from ..utils.eve import get_type_name
from ..utils.menu_badge import compute_menu_badge_count

logger = get_extension_logger(__name__)

# When a schedule carries no usable timestamps there is no window to bound the
# candidate jobs with, so fall back to a recent slice rather than all history.
TRACKING_FALLBACK_LOOKBACK = timedelta(days=30)
TRACKING_JOBS_SCOPE = "esi-industry.read_character_jobs.v1"
# Browser auto-refresh interval for opted-in tracking. Each refresh is also
# throttled per character server-side, so this only bounds the page's polling.
TRACKING_AUTO_REFRESH_SECONDS = 15 * 60


def _get_owned_character_ids(user) -> set[int]:
    """Character IDs the user demonstrably owns.

    A valid token proves ownership; so does an industry job already stored
    against this account. Either is enough to accept a browser-supplied ID.
    """
    owned: set[int] = set()
    try:
        owned.update(
            int(character_id)
            for character_id in Token.objects.filter(user=user).values_list(
                "character_id", flat=True
            )
            if character_id
        )
    except Exception:
        logger.exception("Unable to read tokens for user %s", getattr(user, "id", None))
    owned.update(
        int(character_id)
        for character_id in IndustryJob.objects.filter(owner_user=user)
        .values_list("character_id", flat=True)
        .distinct()
        if character_id
    )
    return owned


def _read_ui_state(simulation) -> dict:
    """Normalize a stored snapshot on the way out.

    migrate_ui_state used to run only on save, so a row written by an older
    client was handed to the browser unversioned and was only fixed as a side
    effect of the next save. An oversized legacy row is served as-is rather
    than failing the load.
    """
    if simulation is None:
        return {}
    try:
        return migrate_ui_state(simulation.ui_state)
    except StateTooLargeError:
        logger.warning(
            "Serving oversized ui_state for simulation %s without migration",
            simulation.id,
        )
        return simulation.ui_state if isinstance(simulation.ui_state, dict) else {}


def _production_asset_progress_key(user_id: int) -> str:
    """Mirror of the sell-assets progress key.

    The same string is already duplicated between tasks/material_exchange.py
    and views/material_exchange.py, so it is an established cross-module
    contract rather than a private detail.
    """
    return f"indy_hub:material_exchange:sell_assets_refresh:{int(user_id)}"


def _get_or_store_tracking_schedule(simulation, candidate, *, replace: bool = False):
    """Return the schedule snapshot tracking is reconciling against.

    The snapshot is stored with the simulation on first opt-in and is
    authoritative from then on. Previously the endpoint reconciled whatever
    schedule the browser posted, which meant "planned" was whatever the client
    said it was; a stale tab or an edited payload could silently redefine it.

    Returns (schedule, stored_at_iso).
    """
    ui_state = simulation.ui_state if isinstance(simulation.ui_state, dict) else {}
    tracking = ui_state.get("scheduleTracking")
    tracking = tracking if isinstance(tracking, dict) else {}
    stored = tracking.get("schedule")

    if isinstance(stored, dict) and stored.get("jobs") and not replace:
        return stored, tracking.get("scheduleStoredAt")

    # Accept a client snapshot only to establish (or explicitly replace) it.
    snapshot = candidate if isinstance(candidate, dict) else {}
    if isinstance(snapshot.get("schedule"), dict):
        snapshot = snapshot["schedule"]
    if not snapshot.get("jobs"):
        # Fall back to the saved build schedule before giving up.
        saved = ui_state.get("buildSchedule")
        if isinstance(saved, dict):
            saved = (
                saved.get("schedule")
                if isinstance(saved.get("schedule"), dict)
                else saved
            )
            if isinstance(saved, dict) and saved.get("jobs"):
                snapshot = saved
    if not snapshot.get("jobs"):
        return {}, tracking.get("scheduleStoredAt")

    stored_at = timezone.now().isoformat()
    tracking["schedule"] = snapshot
    tracking["scheduleStoredAt"] = stored_at
    ui_state["scheduleTracking"] = tracking
    try:
        simulation.ui_state = migrate_ui_state(ui_state)
    except StateTooLargeError:
        # A schedule big enough to blow the snapshot budget is not worth
        # refusing the refresh over; reconcile against it without persisting.
        logger.warning(
            "Tracking schedule too large to persist for simulation %s", simulation.id
        )
        return snapshot, None
    simulation.save(update_fields=["ui_state", "updated_at"])
    return snapshot, stored_at


def _get_or_create_tracking_anchor(simulation, *, reset: bool = False):
    """Return the absolute start time the planned offsets are measured from.

    Stamped server-side on first use and persisted with the simulation so
    repeated refreshes compare against a stable window.
    """
    ui_state = simulation.ui_state if isinstance(simulation.ui_state, dict) else {}
    tracking = ui_state.get("scheduleTracking")
    tracking = tracking if isinstance(tracking, dict) else {}
    existing = tracking.get("trackingStartedAt")
    if existing and not reset:
        return existing

    anchor = timezone.now().isoformat()
    tracking["trackingStartedAt"] = anchor
    ui_state["scheduleTracking"] = tracking
    # Round-trip through the migrator so this third write path cannot store a
    # snapshot the save/load paths would consider unversioned.
    simulation.ui_state = migrate_ui_state(ui_state)
    simulation.save(update_fields=["ui_state", "updated_at"])
    return anchor


MENU_BADGE_CACHE_TTL_SECONDS = 45
BLUEPRINT_SCOPE_SET = [
    "esi-characters.read_blueprints.v1",
    "esi-universe.read_structures.v1",
]


def _to_serializable(value):
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, dict):
        return {k: _to_serializable(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_to_serializable(item) for item in value]
    return value


def _parse_optional_int(raw_value) -> int | None:
    try:
        parsed = int(str(raw_value or "").strip())
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0 else None


def _parse_optional_float(raw_value) -> float | None:
    try:
        parsed = float(str(raw_value or "").strip())
    except (TypeError, ValueError):
        return None
    return parsed


def _normalize_snapshot_skill_levels(raw_value) -> dict[int, int]:
    normalized: dict[int, int] = {}
    if not isinstance(raw_value, dict):
        return normalized

    for skill_id, entry in raw_value.items():
        try:
            numeric_skill_id = int(skill_id)
        except (TypeError, ValueError):
            continue

        if isinstance(entry, dict):
            level = int(entry.get("active") or entry.get("trained") or 0)
        else:
            level = int(entry or 0)

        if numeric_skill_id > 0 and level > 0:
            normalized[numeric_skill_id] = level

    return normalized


def _get_schedule_character_skill_levels(
    user, character_ids: list[int]
) -> dict[int, dict[int, int]]:
    """Load cached character skill levels and refresh missing entries when possible."""
    normalized_ids = sorted(
        {int(character_id) for character_id in character_ids if int(character_id) > 0}
    )
    if not normalized_ids:
        return {}

    snapshots = {
        snapshot.character_id: snapshot
        for snapshot in IndustrySkillSnapshot.objects.filter(
            owner_user=user,
            character_id__in=normalized_ids,
        )
    }
    results: dict[int, dict[int, int]] = {
        character_id: _normalize_snapshot_skill_levels(
            getattr(snapshots.get(character_id), "skill_levels", {})
        )
        for character_id in normalized_ids
    }

    missing_character_ids = [
        character_id for character_id in normalized_ids if not results.get(character_id)
    ]
    if not missing_character_ids:
        return results

    for character_id in missing_character_ids:
        try:
            levels = shared_client.fetch_character_skill_levels(character_id)
            snapshot = update_skill_snapshot(user, character_id, levels)
            results[character_id] = _normalize_snapshot_skill_levels(
                snapshot.skill_levels
            )
        except Exception as exc:
            logger.warning(
                "Unable to refresh schedule skill snapshot for %s: %s",
                character_id,
                exc,
            )

    return results


def _normalize_everef_fee_query_params(
    raw_query: dict[str, object],
) -> dict[str, object]:
    """Normalize/guard optional query params before calling EVERef."""
    normalized = dict(raw_query or {})

    # Guard security to known enum values.
    security = str(normalized.get("security", "") or "").strip().upper()
    valid_security = {"HIGH_SEC", "LOW_SEC", "NULL_SEC"}
    if security in valid_security:
        normalized["security"] = security
    else:
        normalized.pop("security", None)

    # If system_id is present, let EVERef derive security/cost indices from that
    # system to avoid conflicting parameter combinations.
    system_id = _parse_optional_int(normalized.get("system_id"))
    if system_id:
        normalized["system_id"] = system_id
        normalized.pop("security", None)
        for key in (
            "manufacturing_cost",
            "invention_cost",
            "copying_cost",
            "reaction_cost",
            "researching_me_cost",
            "researching_te_cost",
        ):
            normalized.pop(key, None)
    else:
        normalized.pop("system_id", None)

    # Keep only positive rig IDs and remove duplicates while preserving order.
    rig_ids = normalized.get("rig_id")
    if isinstance(rig_ids, list):
        seen: set[int] = set()
        clean_rigs: list[int] = []
        for value in rig_ids:
            parsed = _parse_optional_int(value)
            if not parsed or parsed in seen:
                continue
            seen.add(parsed)
            clean_rigs.append(parsed)
        if clean_rigs:
            normalized["rig_id"] = clean_rigs
        else:
            normalized.pop("rig_id", None)

    # Normalize alpha to literal strings expected by query passthrough.
    alpha_raw = str(normalized.get("alpha", "") or "").strip().lower()
    if alpha_raw in {"1", "true", "yes", "on"}:
        normalized["alpha"] = "true"
    elif alpha_raw in {"0", "false", "no", "off"}:
        normalized["alpha"] = "false"
    else:
        normalized.pop("alpha", None)

    return normalized


@login_required
@require_http_methods(["GET"])
def menu_badge_count(request):
    """Return current Indy Hub menu badge count for live menu update."""
    if not request.user.has_perm("indy_hub.can_access_indy_hub"):
        return JsonResponse({"count": 0}, status=403)

    cache_key = f"indy_hub:menu_badge_count:{request.user.id}"
    refresh_lock_key = f"indy_hub:menu_badge_count_refreshing:{request.user.id}"
    count = cache.get(cache_key)
    if count is None:
        try:
            if cache.add(refresh_lock_key, 1, 30):
                count = compute_menu_badge_count(int(request.user.id))
                cache.set(cache_key, count, MENU_BADGE_CACHE_TTL_SECONDS)
                cache.delete(refresh_lock_key)
            else:
                count = 0
        except Exception:
            count = 0
    return JsonResponse({"count": int(count or 0)})


def _collect_payload_type_ids(materials_tree, product_type_ids=None) -> set[int]:
    """Every type in the tree plus the final products."""
    collected: set[int] = set()
    if product_type_ids:
        if isinstance(product_type_ids, (list, set, tuple)):
            for pt in product_type_ids:
                try:
                    pt_int = int(pt)
                    if pt_int > 0:
                        collected.add(pt_int)
                except (TypeError, ValueError):
                    pass
        else:
            try:
                pt_int = int(product_type_ids)
                if pt_int > 0:
                    collected.add(pt_int)
            except (TypeError, ValueError):
                pass

    def walk(nodes):
        for node in nodes or []:
            if not isinstance(node, dict):
                continue
            node_type_id = node.get("type_id") or node.get("typeId")
            try:
                node_type_id = int(node_type_id)
            except (TypeError, ValueError):
                node_type_id = 0
            if node_type_id > 0:
                collected.add(node_type_id)
            walk(node.get("sub_materials"))

    walk(materials_tree)
    return collected


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["GET", "POST"])
def craft_bp_payload(request, type_id: int | None = None):
    """Return the craft blueprint payload as JSON for a single blueprint or multi-product manifest.

    This is used by the V2 UI to simulate profitability across single or multiple products,
    pooling intermediate components and calculating shared manufacturing cycles.
    """
    emit_view_analytics_event(view_name="api.craft_bp_payload", request=request)

    debug_enabled = str(request.GET.get("indy_debug", "")).strip() in {
        "1",
        "true",
        "yes",
    } or str(request.GET.get("debug", "")).strip() in {"1", "true", "yes"}

    # Parse request data (support GET query params and POST JSON bodies)
    body_data: dict[str, object] = {}
    if request.method == "POST" and request.body:
        try:
            body_data = json.loads(request.body)
        except json.JSONDecodeError:
            body_data = {}

    try:
        num_runs = max(1, int(request.GET.get("runs") or body_data.get("runs") or 1))
    except (TypeError, ValueError):
        num_runs = 1

    try:
        me = int(request.GET.get("me") or body_data.get("me") or 0)
    except (TypeError, ValueError):
        me = 0
    try:
        te = int(request.GET.get("te") or body_data.get("te") or 0)
    except (TypeError, ValueError):
        te = 0

    structure_bonus_raw = _parse_optional_float(
        request.GET.get("build_structure_material_bonus")
        or body_data.get("build_structure_material_bonus")
    )
    rig_bonus_raw = _parse_optional_float(
        request.GET.get("build_rig_material_bonus")
        or body_data.get("build_rig_material_bonus")
    )
    effective_bonus_raw = _parse_optional_float(
        request.GET.get("build_effective_material_bonus")
        or body_data.get("build_effective_material_bonus")
    )
    structure_bonus = max(0.0, min(1.0, float(structure_bonus_raw or 0.0)))
    rig_bonus = max(0.0, min(1.0, float(rig_bonus_raw or 0.0)))
    if effective_bonus_raw is None:
        effective_material_bonus = 1.0 - ((1.0 - structure_bonus) * (1.0 - rig_bonus))
    else:
        effective_material_bonus = max(0.0, min(1.0, float(effective_bonus_raw)))

    # Parse per-blueprint ME/TE overrides: me_<bpTypeId>, te_<bpTypeId>, or blueprint_efficiencies list
    me_te_configs: dict[int, dict[str, int]] = {}
    for key, value in request.GET.items():
        if not value:
            continue
        if key.startswith("me_"):
            try:
                bp_type_id = int(key.replace("me_", ""))
                me_value = int(value)
                me_te_configs.setdefault(bp_type_id, {})["me"] = me_value
            except (ValueError, TypeError):
                continue
        elif key.startswith("te_"):
            try:
                bp_type_id = int(key.replace("te_", ""))
                te_value = int(value)
                me_te_configs.setdefault(bp_type_id, {})["te"] = te_value
            except (ValueError, TypeError):
                continue

    for eff in (
        body_data.get("blueprint_efficiencies") or body_data.get("me_te_configs") or []
    ):
        if isinstance(eff, dict):
            bp_t_id = int(eff.get("blueprint_type_id") or 0)
            if bp_t_id > 0:
                me_te_configs.setdefault(bp_t_id, {})["me"] = int(
                    eff.get("material_efficiency") or eff.get("me") or 0
                )
                me_te_configs.setdefault(bp_t_id, {})["te"] = int(
                    eff.get("time_efficiency") or eff.get("te") or 0
                )

    # Parse products manifest
    products_manifest: list[dict] = []
    raw_products = body_data.get("products")
    if not raw_products and "products" in request.GET:
        raw_products_param = request.GET.get("products", "").strip()
        if raw_products_param:
            try:
                raw_products = json.loads(raw_products_param)
            except json.JSONDecodeError:
                raw_products = None

    if isinstance(raw_products, list) and raw_products:
        for p in raw_products:
            if isinstance(p, dict):
                p_bp_id = int(p.get("blueprint_type_id") or p.get("type_id") or 0)
                if p_bp_id > 0:
                    p_runs = max(1, int(p.get("runs", 1) or 1))
                    p_me = int(
                        p.get("me")
                        if p.get("me") is not None
                        else me_te_configs.get(p_bp_id, {}).get("me", me)
                    )
                    p_te = int(
                        p.get("te")
                        if p.get("te") is not None
                        else me_te_configs.get(p_bp_id, {}).get("te", te)
                    )
                    products_manifest.append(
                        {
                            "blueprint_type_id": p_bp_id,
                            "blueprint_name": p.get("blueprint_name", ""),
                            "runs": p_runs,
                            "me": p_me,
                            "te": p_te,
                            "sort_order": int(
                                p.get("sort_order", len(products_manifest))
                            ),
                        }
                    )

    # Fallback to single product from URL / query params
    if not products_manifest and type_id:
        p_bp_id = int(type_id)
        if p_bp_id > 0:
            products_manifest.append(
                {
                    "blueprint_type_id": p_bp_id,
                    "runs": num_runs,
                    "me": me,
                    "te": te,
                    "sort_order": 0,
                }
            )

    if not products_manifest:
        return JsonResponse(
            {"error": "No valid products or blueprint type_id provided"}, status=400
        )

    # Set root blueprint ME/TE in me_te_configs if not already present
    for p in products_manifest:
        bp_t_id = p["blueprint_type_id"]
        me_te_configs.setdefault(bp_t_id, {})
        if "me" not in me_te_configs[bp_t_id]:
            me_te_configs[bp_t_id]["me"] = p["me"]
        if "te" not in me_te_configs[bp_t_id]:
            me_te_configs[bp_t_id]["te"] = p["te"]

    # Calculate BOM
    payload = build_multi_product_materials_tree(
        products_manifest,
        me_te_map=me_te_configs,
        structure_bonus=structure_bonus,
        rig_bonus=rig_bonus,
        effective_material_bonus=effective_material_bonus,
    )

    # Collect all type IDs across tree and products
    all_product_type_ids = [
        int(p["product_type_id"])
        for p in payload.get("products", [])
        if p.get("product_type_id")
    ]
    collected_type_ids = _collect_payload_type_ids(
        payload.get("materials_tree", []),
        all_product_type_ids,
    )

    price_estimates = capital_estimates_for_types(collected_type_ids)
    payload["price_estimates"] = price_estimates

    if price_estimates:
        payload = build_multi_product_materials_tree(
            products_manifest,
            me_te_map=me_te_configs,
            structure_bonus=structure_bonus,
            rig_bonus=rig_bonus,
            effective_material_bonus=effective_material_bonus,
            price_estimates=price_estimates,
        )
        payload["price_estimates"] = price_estimates

    if debug_enabled:
        payload["_debug"] = _to_serializable(
            {
                "products_manifest_count": len(products_manifest),
                "structure_bonus": float(structure_bonus),
                "rig_bonus": float(rig_bonus),
                "effective_material_bonus": float(effective_material_bonus),
                "collected_type_ids_count": len(collected_type_ids),
            }
        )

    return JsonResponse(_to_serializable(payload))


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
def fuzzwork_price(request):
    emit_view_analytics_event(view_name="api.fuzzwork_price", request=request)
    """
    Get item prices from Fuzzwork API.

    This view fetches current market prices for EVE Online items
    from the Fuzzwork Market API service.
    Supports both single type_id and comma-separated multiple type_ids.
    """
    type_id = request.GET.get("type_id")
    full = str(request.GET.get("full", "")).strip().lower() in {"1", "true", "yes"}
    if not type_id:
        return JsonResponse({"error": "type_id parameter required"}, status=400)

    try:
        # Support multiple type IDs separated by commas
        type_ids = [t.strip() for t in type_id.split(",") if t.strip()]
        if not type_ids:
            return JsonResponse({"error": "Invalid type_id parameter"}, status=400)

        # Remove duplicates and join back
        unique_type_ids = list(set(type_ids))
        # Local
        from ..services.fuzzwork import (
            FuzzworkError,
            fetch_fuzzwork_aggregates,
        )

        # Fetch price data from Fuzzwork API
        data = fetch_fuzzwork_aggregates(unique_type_ids, timeout=10)

        # Optional: return the full Fuzzwork payload for each requested typeId.
        # This is used by the "Calcul" tab for deep inspection.
        if full:
            result = {}
            for tid in unique_type_ids:
                # Fuzzwork keys are strings in the aggregates response.
                result[tid] = data.get(tid, {})
            return JsonResponse(result)

        # Return simplified price data (use sell.min for material costs, sell.min for products)
        result = {}
        for tid in unique_type_ids:
            if tid in data:
                item_data = data[tid]
                # Use sell.min as the default price (what you'd pay to buy)
                sell_min = float(item_data.get("sell", {}).get("min", 0))
                result[tid] = sell_min
            else:
                result[tid] = 0

        return JsonResponse(result)

    except FuzzworkError as e:
        logger.error(f"Error fetching price data from Fuzzwork: {e}")
        return JsonResponse({"error": "Unable to fetch price data"}, status=503)
    except (ValueError, KeyError) as e:
        logger.error(f"Error parsing price data: {e}")
        return JsonResponse({"error": "Invalid data received"}, status=500)


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["GET"])
def craft_build_environment(request):
    """Resolve craft build environment from system name/id and return structure options."""
    emit_view_analytics_event(view_name="api.craft_build_environment", request=request)

    system_text = str(request.GET.get("system", "") or "").strip()
    explicit_system_id = _parse_optional_int(request.GET.get("system_id"))
    selected_structure_id = _parse_optional_int(request.GET.get("structure_id"))

    if not system_text and explicit_system_id is None:
        return JsonResponse(
            {
                "resolved": False,
                "system": None,
                "structures": [],
                "selected_structure_id": selected_structure_id,
                "error": "system parameter required",
            },
            status=200,
        )

    context = resolve_craft_system_context(
        user=request.user,
        system_text=system_text,
        system_id=explicit_system_id,
        include_structures=True,
    )
    system_payload = context.get("system")
    structures = context.get("structures") or []
    if not isinstance(structures, list):
        structures = []

    for row in structures:
        if not isinstance(row, dict):
            continue
        row.setdefault("structure_type_id", None)
        row.setdefault("structure_type_key", "")
        row.setdefault("structure_type_name", "")
        row.setdefault("material_bonus", 0.0)
        row.setdefault("rig_keys", [])
        row.setdefault("rig_type_ids", [])
        row.setdefault("facility_tax", None)

    resolved = bool(system_payload)
    if not resolved:
        return JsonResponse(
            {
                "resolved": False,
                "system": None,
                "structures": [],
                "selected_structure_id": selected_structure_id,
                "error": "system_not_found",
            },
            status=200,
        )

    if selected_structure_id is not None:
        matching = [
            row
            for row in structures
            if int(row.get("structure_id") or 0) == int(selected_structure_id)
        ]
        if not matching:
            selected_structure_id = None

    return JsonResponse(
        {
            "resolved": True,
            "system": system_payload,
            "structures": structures,
            "selected_structure_id": selected_structure_id,
        },
        status=200,
    )


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["GET"])
def craft_bpc_contracts(request):
    """Return public Jita BPC contracts for one or more blueprint type IDs."""
    emit_view_analytics_event(view_name="api.craft_bpc_contracts", request=request)

    raw_ids = str(request.GET.get("blueprint_type_ids", "")).strip()
    if not raw_ids:
        return JsonResponse({"contracts_by_blueprint": {}}, status=200)

    parsed_ids: list[int] = []
    for raw in raw_ids.split(","):
        try:
            type_id = int(str(raw).strip())
        except (TypeError, ValueError):
            continue
        if type_id > 0 and type_id not in parsed_ids:
            parsed_ids.append(type_id)

    # Keep the endpoint bounded since every type can trigger multiple ESI requests.
    parsed_ids = parsed_ids[:20]
    if not parsed_ids:
        return JsonResponse({"contracts_by_blueprint": {}}, status=200)
    force_refresh = str(request.GET.get("force", "")).strip().lower() in {
        "1",
        "true",
        "yes",
    }

    # ``force`` never fetches inline: it queues the background sync, which
    # keeps its own global rate limit, and only when the cache is stale.
    refresh_queued = request_public_jita_contract_refresh() if force_refresh else False
    cache_meta = get_public_jita_contract_cache_meta()

    contracts_by_blueprint: dict[str, list[dict]] = {}
    failures: dict[str, str] = {}

    for blueprint_type_id in parsed_ids:
        try:
            offers = get_public_jita_bpc_offers(
                blueprint_type_id=blueprint_type_id,
                max_offers=500,
            )
        except Exception as exc:
            logger.warning(
                "Unable to fetch DB-cached public contracts for blueprint %s: %s",
                blueprint_type_id,
                exc,
            )
            offers = []
            failures[str(blueprint_type_id)] = str(exc)[:220]
        contracts_by_blueprint[str(blueprint_type_id)] = offers

    logger.info(
        "craft_bpc_contracts user=%s requested=%s force=%s failures=%s",
        request.user.id,
        parsed_ids,
        force_refresh,
        failures,
    )

    return JsonResponse(
        {
            "contracts_by_blueprint": contracts_by_blueprint,
            "errors": failures,
            "cache_ttl_seconds": int(cache_meta.get("cache_ttl_seconds") or 3600),
            "cached_at": str(cache_meta.get("cached_at") or ""),
            "expires_at": str(cache_meta.get("expires_at") or ""),
            "fetched_at": timezone.now().isoformat(),
            "is_cached": bool(cache_meta.get("is_cached")),
            "last_synced": str(cache_meta.get("last_synced") or ""),
            "cache_age_seconds": cache_meta.get("cache_age_seconds"),
            "refresh_failed": bool(cache_meta.get("refresh_failed")),
            "last_error": str(cache_meta.get("last_error") or ""),
            "last_failure_at": str(cache_meta.get("last_failure_at") or ""),
            "refresh_queued": bool(refresh_queued or cache_meta.get("refresh_queued")),
        },
        status=200,
    )


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["POST"])
def craft_sync_owned_bpcs(request):
    """Queue a refresh of the user's owned blueprints/BPCs from ESI."""
    emit_view_analytics_event(view_name="api.craft_sync_owned_bpcs", request=request)

    try:
        blueprint_tokens = (
            Token.objects.filter(user=request.user)
            .require_scopes(BLUEPRINT_SCOPE_SET)
            .require_valid()
        )
    except Exception:
        blueprint_tokens = Token.objects.none()

    if not blueprint_tokens.exists():
        return JsonResponse(
            {
                "scheduled": False,
                "error": "missing_blueprint_tokens",
                "message": "No valid blueprint token found. Re-authorize blueprint scopes first.",
            },
            status=400,
        )

    try:
        scheduled, remaining = request_manual_refresh(
            MANUAL_REFRESH_KIND_BLUEPRINTS,
            request.user.id,
            priority=5,
        )
    except Exception as exc:
        logger.exception(
            "Failed to queue owned BPC refresh for user %s: %s", request.user.id, exc
        )
        return JsonResponse(
            {
                "scheduled": False,
                "error": "queue_failed",
                "message": "Failed to queue blueprint refresh.",
            },
            status=500,
        )

    if scheduled:
        return JsonResponse(
            {
                "scheduled": True,
                "message": "Owned BPC refresh queued. Reload in about a minute.",
            },
            status=200,
        )

    if remaining is None:
        return JsonResponse(
            {
                "scheduled": False,
                "error": "inactive_or_missing_scope",
                "message": "Refresh skipped because the character is offline or missing required scope.",
            },
            status=200,
        )

    retry_seconds = max(1, int(ceil(remaining.total_seconds())))
    retry_minutes = max(1, int(ceil(retry_seconds / 60)))
    return JsonResponse(
        {
            "scheduled": False,
            "error": "cooldown",
            "retry_seconds": retry_seconds,
            "retry_minutes": retry_minutes,
            "message": f"Blueprint refresh is on cooldown. Retry in about {retry_minutes} minute(s).",
        },
        status=200,
    )


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["GET"])
def craft_industry_fees(request):
    """Return manufacturing-only EVERef job fees for craft planner jobs."""
    emit_view_analytics_event(view_name="api.craft_industry_fees", request=request)

    raw_jobs = str(request.GET.get("jobs", "")).strip()
    if not raw_jobs:
        return JsonResponse(
            {"jobs": [], "total_job_cost": 0, "total_api_cost": 0, "errors": []},
            status=200,
        )

    jobs: list[tuple[int, int]] = []
    for raw in raw_jobs.split(","):
        token = str(raw or "").strip()
        if ":" not in token:
            continue
        left, right = token.split(":", 1)
        try:
            product_id = int(left.strip())
            runs = max(1, int(right.strip()))
        except (TypeError, ValueError):
            continue
        if product_id <= 0:
            continue
        jobs.append((product_id, runs))

    if not jobs:
        return JsonResponse(
            {"jobs": [], "total_job_cost": 0, "total_api_cost": 0, "errors": []},
            status=200,
        )

    # Keep this bounded to avoid bursty fan-out.
    jobs = jobs[:40]

    optional_query: dict[str, object] = {}
    string_fields = [
        "security",
        "material_prices",
    ]
    for field_name in string_fields:
        value = str(request.GET.get(field_name, "")).strip()
        if value:
            optional_query[field_name] = value

    int_fields = [
        "structure_type_id",
        "system_id",
        "decryptor_id",
    ]
    for field_name in int_fields:
        raw_value = str(request.GET.get(field_name, "")).strip()
        if not raw_value:
            continue
        try:
            parsed = int(raw_value)
        except (TypeError, ValueError):
            continue
        if parsed > 0:
            optional_query[field_name] = parsed

    float_fields = [
        "manufacturing_cost",
        "invention_cost",
        "copying_cost",
        "reaction_cost",
        "researching_me_cost",
        "researching_te_cost",
        "facility_tax",
        "system_cost_bonus",
    ]
    for field_name in float_fields:
        raw_value = str(request.GET.get(field_name, "")).strip()
        if not raw_value:
            continue
        try:
            parsed = float(raw_value)
        except (TypeError, ValueError):
            continue
        optional_query[field_name] = parsed

    alpha_raw = str(request.GET.get("alpha", "")).strip().lower()
    if alpha_raw in {"1", "true", "yes", "on"}:
        optional_query["alpha"] = "true"
    elif alpha_raw in {"0", "false", "no", "off"}:
        optional_query["alpha"] = "false"

    rig_ids = []
    for raw_rig in request.GET.getlist("rig_id"):
        try:
            rig_id = int(str(raw_rig).strip())
        except (TypeError, ValueError):
            continue
        if rig_id > 0:
            rig_ids.append(rig_id)
    if rig_ids:
        optional_query["rig_id"] = rig_ids

    # Optional passthrough for advanced skill/index params:
    # extra_params=invention_cost=0.02&advanced_industry=5
    extra_params_raw = str(request.GET.get("extra_params", "")).strip()
    if extra_params_raw:
        for key, value in parse_qsl(extra_params_raw, keep_blank_values=False):
            safe_key = str(key or "").strip().lower()
            safe_value = str(value or "").strip()
            if not safe_key or not safe_value:
                continue
            if not safe_key.replace("_", "").isalnum():
                continue
            if safe_key in optional_query:
                continue
            optional_query[safe_key] = safe_value

    optional_query = _normalize_everef_fee_query_params(optional_query)

    logger.warning(
        "craft_industry_fees hit user=%s jobs=%s options=%s",
        request.user.id,
        len(jobs),
        sorted(optional_query.keys()),
    )

    response_jobs = []
    errors = []
    total_job_cost = Decimal("0")
    total_api_cost = Decimal("0")

    for product_id, runs in jobs:
        # Detect if this is a reaction or manufacturing blueprint
        # by checking which blueprint produces this product
        try:
            # AA Example App
            from indy_hub.models import SdeIndustryActivityProduct

            # Try to find the blueprint for this product
            blueprint_activity = (
                SdeIndustryActivityProduct.objects.filter(
                    product_eve_type_id=product_id
                )
                .values_list("eve_type_id", "activity_id")
                .first()
            )

            if blueprint_activity:
                blueprint_id, activity_id = blueprint_activity
                is_reaction = activity_id == 11  # 11 is reactions
            else:
                is_reaction = False
        except Exception:
            is_reaction = False

        # Determine which section to use for fee calculation
        fee_section = "reactions" if is_reaction else "manufacturing"

        cache_key = (
            "indy_hub:craft_industry_fee:v2:"
            f"{product_id}:{runs}:{fee_section}:"
            f"{json.dumps(optional_query, sort_keys=True, default=str)}"
        )
        cached = cache.get(cache_key)
        if cached is not None:
            response_jobs.append(cached)
            total_job_cost += Decimal(str(cached.get("total_job_cost") or 0))
            total_api_cost += Decimal(str(cached.get("total_api_cost") or 0))
            continue

        try:
            payload = fetch_industry_cost(
                product_id=product_id,
                runs=runs,
                query_params=optional_query,
            )
            summary = summarize_job_fees(
                payload,
                included_sections={fee_section},
            )
            row = {
                "product_id": product_id,
                "runs": runs,
                "total_job_cost": float(summary["total_job_cost"]),
                "total_api_cost": float(summary["total_api_cost"]),
                "section_job_costs": summary["section_job_costs"],
                "activity_type": fee_section,
            }
            cache.set(cache_key, row, 300)
            response_jobs.append(row)
            total_job_cost += Decimal(str(row["total_job_cost"]))
            total_api_cost += Decimal(str(row["total_api_cost"]))
        except EVERefError as exc:
            errors.append(
                {
                    "product_id": product_id,
                    "runs": runs,
                    "error": str(exc),
                }
            )

    return JsonResponse(
        {
            "jobs": response_jobs,
            "total_job_cost": float(total_job_cost),
            "total_api_cost": float(total_api_cost),
            "errors": errors,
        },
        status=200,
    )


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["POST"])
def save_production_config(request):
    emit_view_analytics_event(view_name="api.save_production_config", request=request)
    """
    Save complete production configuration to database.

    Supports both single-blueprint configurations and multi-product manifests.
    """
    try:
        data = json.loads(request.body)
        raw_products = data.get("products")
        if not raw_products and isinstance(data.get("ui_state"), dict):
            raw_products = data.get("ui_state", {}).get("products")

        products_to_save: list[dict] = []
        if isinstance(raw_products, list) and raw_products:
            for idx, p in enumerate(raw_products):
                if isinstance(p, dict):
                    bp_id = int(p.get("blueprint_type_id") or p.get("type_id") or 0)
                    if bp_id > 0:
                        p_runs = max(1, int(p.get("runs", 1) or 1))
                        bp_name = (
                            p.get("blueprint_name")
                            or get_type_name(bp_id)
                            or f"Blueprint {bp_id}"
                        )
                        sort_order = int(p.get("sort_order", idx) or idx)
                        products_to_save.append(
                            {
                                "blueprint_type_id": bp_id,
                                "blueprint_name": bp_name,
                                "runs": p_runs,
                                "sort_order": sort_order,
                            }
                        )

        blueprint_type_id = data.get("blueprint_type_id")
        if not blueprint_type_id and products_to_save:
            blueprint_type_id = products_to_save[0]["blueprint_type_id"]

        if not blueprint_type_id and not products_to_save:
            return JsonResponse({"error": "blueprint_type_id is required"}, status=400)

        runs = int(data.get("runs", 1) or 1)
        if products_to_save and "runs" not in data:
            runs = sum(p["runs"] for p in products_to_save)
        if runs < 1:
            runs = 1

        if not products_to_save and blueprint_type_id:
            bp_id = int(blueprint_type_id)
            bp_name = (
                data.get("blueprint_name")
                or get_type_name(bp_id)
                or f"Blueprint {bp_id}"
            )
            products_to_save.append(
                {
                    "blueprint_type_id": bp_id,
                    "blueprint_name": bp_name,
                    "runs": runs,
                    "sort_order": 0,
                }
            )

        simulation_id_raw = data.get("simulation_id")
        simulation_id = None
        if simulation_id_raw not in (None, "", 0, "0"):
            try:
                simulation_id = int(simulation_id_raw)
            except (TypeError, ValueError):
                return JsonResponse(
                    {"error": "simulation_id must be an integer"}, status=400
                )

        simulation_name = " ".join(str(data.get("simulation_name", "")).split())
        with transaction.atomic():
            # Create or update the simulation
            simulation = None
            created = False
            ui_state = migrate_ui_state(data.get("ui_state", {}))
            if simulation_id:
                simulation = (
                    ProductionSimulation.objects.select_for_update()
                    .filter(
                        id=simulation_id,
                        user=request.user,
                    )
                    .first()
                )
                if simulation is None:
                    return JsonResponse({"error": "simulation not found"}, status=404)
            else:
                simulation = ProductionSimulation(
                    user=request.user,
                    blueprint_type_id=blueprint_type_id,
                    blueprint_name=data.get(
                        "blueprint_name",
                        (
                            products_to_save[0]["blueprint_name"]
                            if products_to_save
                            else f"Blueprint {blueprint_type_id}"
                        ),
                    ),
                    runs=runs,
                    simulation_name=simulation_name,
                    active_tab=data.get("active_tab", "materials"),
                    ui_state=ui_state,
                    estimated_cost=data.get("estimated_cost", 0),
                    estimated_revenue=data.get("estimated_revenue", 0),
                    estimated_profit=data.get("estimated_profit", 0),
                )
                created = True

            if not created:
                # Update the existing simulation
                simulation.blueprint_type_id = blueprint_type_id
                simulation.blueprint_name = data.get(
                    "blueprint_name",
                    (
                        products_to_save[0]["blueprint_name"]
                        if products_to_save
                        else simulation.blueprint_name
                    ),
                )
                simulation.runs = runs
                simulation.simulation_name = (
                    simulation_name or simulation.simulation_name
                )
                simulation.active_tab = data.get("active_tab", simulation.active_tab)
                simulation.ui_state = ui_state
                simulation.estimated_cost = data.get(
                    "estimated_cost", simulation.estimated_cost
                )
                simulation.estimated_revenue = data.get(
                    "estimated_revenue", simulation.estimated_revenue
                )
                simulation.estimated_profit = data.get(
                    "estimated_profit", simulation.estimated_profit
                )
                simulation.save()
            else:
                simulation.save()

            # 1. Save child ProductionSimulationProduct records
            ProductionSimulationProduct.objects.filter(simulation=simulation).delete()
            sim_products = []
            for p in products_to_save:
                sim_products.append(
                    ProductionSimulationProduct(
                        simulation=simulation,
                        blueprint_type_id=p["blueprint_type_id"],
                        blueprint_name=p["blueprint_name"],
                        runs=p["runs"],
                        sort_order=p["sort_order"],
                    )
                )
            if sim_products:
                ProductionSimulationProduct.objects.bulk_create(sim_products)

            # 2. Save the Prod/Buy/Useless configurations
            items = data.get("items", [])
            ProductionConfig.objects.filter(simulation=simulation).delete()
            configs = []
            for item in items:
                config = ProductionConfig(
                    user=request.user,
                    simulation=simulation,
                    blueprint_type_id=item.get("blueprint_type_id")
                    or blueprint_type_id
                    or 0,
                    item_type_id=item["type_id"],
                    production_mode=item["mode"],
                    quantity_needed=item.get("quantity", 0),
                    runs=item.get("runs") or runs,
                )
                configs.append(config)
            if configs:
                ProductionConfig.objects.bulk_create(configs)

            simulation.total_items = len(items)
            simulation.total_buy_items = len([i for i in items if i["mode"] == "buy"])
            simulation.total_prod_items = len([i for i in items if i["mode"] == "prod"])

            # 3. Save the blueprint ME/TE efficiencies
            blueprint_efficiencies = data.get("blueprint_efficiencies", [])
            BlueprintEfficiency.objects.filter(simulation=simulation).delete()
            efficiencies = []
            for eff in blueprint_efficiencies:
                efficiency = BlueprintEfficiency(
                    user=request.user,
                    simulation=simulation,
                    blueprint_type_id=eff["blueprint_type_id"],
                    material_efficiency=eff.get("material_efficiency", 0),
                    time_efficiency=eff.get("time_efficiency", 0),
                )
                efficiencies.append(efficiency)
            if efficiencies:
                BlueprintEfficiency.objects.bulk_create(efficiencies)

            # 4. Save the custom prices
            custom_prices = data.get("custom_prices", [])
            CustomPrice.objects.filter(simulation=simulation).delete()
            deduped_prices: dict[tuple[int, bool], dict] = {}
            for price in custom_prices:
                item_type_id = int(price["item_type_id"])
                is_sale_price = bool(price.get("is_sale_price", False))
                deduped_prices[(item_type_id, is_sale_price)] = {
                    "item_type_id": item_type_id,
                    "unit_price": price.get("unit_price", 0),
                    "is_sale_price": is_sale_price,
                }

            prices = []
            for price in deduped_prices.values():
                custom_price = CustomPrice(
                    user=request.user,
                    simulation=simulation,
                    item_type_id=price["item_type_id"],
                    unit_price=price["unit_price"],
                    is_sale_price=price["is_sale_price"],
                )
                prices.append(custom_price)

            if prices:
                CustomPrice.objects.bulk_create(prices)

            simulation.save()

        return JsonResponse(
            {
                "success": True,
                "simulation_id": simulation.id,
                "simulation_created": created,
                "saved_products": len(sim_products),
                "saved_items": len(items),
                "saved_efficiencies": len(blueprint_efficiencies),
                "saved_prices": len(prices),
                "message": "Complete production configuration saved successfully",
            }
        )

    except StateTooLargeError as exc:
        return JsonResponse(
            {
                "error": "ui_state_too_large",
                "message": (
                    "This simulation snapshot is too large to save "
                    f"({exc.size} bytes, limit {exc.limit})."
                ),
            },
            status=413,
        )
    except IntegrityError:
        return JsonResponse(
            {
                "error": "simulation_name_taken",
                "message": "You already have a simulation with this name.",
            },
            status=409,
        )
    except json.JSONDecodeError:
        return JsonResponse({"error": "Invalid JSON data"}, status=400)
    except Exception as e:
        logger.error(f"Error saving production config: {e}")
        return JsonResponse({"error": "Internal server error"}, status=500)


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["GET", "PUT"])
def production_simulation_preferences(request):
    """Read or update durable simulator defaults for the current user."""
    if request.method == "GET":
        preference = ProductionSimulationPreference.objects.filter(
            user=request.user
        ).first()
        return JsonResponse({"state": preference.state if preference else {}})
    try:
        payload = json.loads(request.body or "{}")
    except json.JSONDecodeError:
        return JsonResponse({"error": "Invalid JSON data"}, status=400)
    incoming_state = normalize_preference_state(payload.get("state", payload))
    preference, _ = ProductionSimulationPreference.objects.get_or_create(
        user=request.user
    )
    state = normalize_preference_state({**(preference.state or {}), **incoming_state})
    preference.state = state
    preference.save(update_fields=["state", "updated_at"])
    return JsonResponse({"success": True, "state": state})


def _parse_type_ids(raw_value: str) -> list[int]:
    type_ids: list[int] = []
    for raw_type_id in str(raw_value or "").split(",")[:MAX_TYPE_FILTER]:
        try:
            type_id = int(raw_type_id)
        except (TypeError, ValueError):
            continue
        if type_id > 0 and type_id not in type_ids:
            type_ids.append(type_id)
    return type_ids


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["GET"])
def production_material_sources(request):
    """Cached personal material locations, named, scoped to the current user."""
    return JsonResponse(list_asset_sources(request.user, blueprints=False))


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["GET"])
def production_bpc_sources(request):
    """Cached personal blueprint locations, for the BPC/BPO source selector."""
    return JsonResponse(list_asset_sources(request.user, blueprints=True))


ASSET_REFRESH_PROGRESS_STALE_SECONDS = 180


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["POST"])
def refresh_production_material_sources(request):
    """Queue a user-scoped refresh of cached personal assets.

    Guarded the same way the buyback sell page guards this task: a click must
    not be able to stack forced ESI fan-out. Checks, in order, the ESI-down
    cooldown the task itself sets, and whether a run is already in flight and
    making progress. Returns 200 with a retry hint rather than 429 -- nothing
    in this codebase emits 429 and every client here expects the payload shape.
    """
    user_id = int(request.user.id)

    cooldown_until = cache.get(me_sell_assets_esi_cooldown_key(user_id))
    if cooldown_until:
        remaining = 0
        try:
            remaining = max(0, int(float(cooldown_until) - timezone.now().timestamp()))
        except (TypeError, ValueError):
            remaining = 0
        return JsonResponse(
            {
                "scheduled": False,
                "error": "esi_down",
                "message": (
                    "The asset service is temporarily unavailable. "
                    "Cached quantities are still usable."
                ),
                "retry_seconds": remaining,
                "retry_minutes": (remaining + 59) // 60 if remaining else 0,
            }
        )

    progress = cache.get(_production_asset_progress_key(user_id)) or {}
    if progress.get("running"):
        last_progress = progress.get("last_progress_at") or 0
        try:
            age = timezone.now().timestamp() - float(last_progress)
        except (TypeError, ValueError):
            age = ASSET_REFRESH_PROGRESS_STALE_SECONDS + 1
        if age <= ASSET_REFRESH_PROGRESS_STALE_SECONDS:
            return JsonResponse(
                {
                    "scheduled": False,
                    "error": "already_running",
                    "message": "An asset refresh is already running.",
                    "retry_seconds": int(ASSET_REFRESH_PROGRESS_STALE_SECONDS - age),
                    "done": progress.get("done"),
                    "total": progress.get("total"),
                }
            )

    try:
        task = refresh_material_exchange_sell_user_assets.delay(user_id)
    except Exception:
        logger.exception("Unable to queue material source refresh for user %s", user_id)
        return JsonResponse({"error": "asset refresh could not be queued"}, status=503)
    return JsonResponse(
        {"scheduled": True, "queued": True, "task_id": getattr(task, "id", None)}
    )


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["GET"])
def refresh_production_material_sources_status(request):
    """Return progress state of the personal asset cache refresh task."""
    user_id = int(request.user.id)
    progress_key = _production_asset_progress_key(user_id)
    state = cache.get(progress_key) or {
        "running": False,
        "finished": False,
        "error": None,
        "total": 0,
        "done": 0,
        "failed": 0,
    }
    if state.get("running"):
        try:
            started_at = float(state.get("started_at") or 0)
            last_progress_at = float(state.get("last_progress_at") or started_at or 0)
            elapsed = timezone.now().timestamp() - last_progress_at
        except (TypeError, ValueError):
            elapsed = 0
        if not state.get("started_at") and not state.get("last_progress_at"):
            elapsed = 999999
        if elapsed > ASSET_REFRESH_PROGRESS_STALE_SECONDS:
            state.update({"running": False, "finished": True, "error": "timeout"})
            cache.set(progress_key, state, 10 * 60)
    return JsonResponse(state)


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["GET"])
def production_material_source_assets(request):
    """Cached quantities for one user-authorized asset location.

    Optional narrowing by character_id, location_flag (e.g. Hangar), and container item_id;
    both follow the container parent chain.
    """
    try:
        location_id = int(request.GET.get("location_id", "0"))
    except (TypeError, ValueError):
        return JsonResponse({"error": "location_id must be an integer"}, status=400)
    if location_id <= 0:
        return JsonResponse({"error": "location_id is required"}, status=400)

    try:
        character_id = int(request.GET.get("character_id", "0") or 0)
    except (TypeError, ValueError):
        character_id = 0

    try:
        container_item_id = int(request.GET.get("container_item_id", "0") or 0)
    except (TypeError, ValueError):
        return JsonResponse(
            {"error": "container_item_id must be an integer"}, status=400
        )

    result = get_source_assets(
        request.user,
        location_id=location_id,
        character_id=max(0, character_id),
        type_ids=_parse_type_ids(request.GET.get("type_ids", "")),
        location_flag=str(request.GET.get("location_flag", "") or "").strip()[:50],
        container_item_id=max(0, container_item_id),
        blueprints=str(request.GET.get("blueprints", "")).strip()
        in {"1", "true", "yes"},
    )
    if result is None:
        return JsonResponse(
            {"error": "location is not available in the user asset cache"}, status=403
        )
    return JsonResponse(result)


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["POST"])
def refresh_production_schedule_tracking(request):
    """Reconcile an opted-in schedule against the user's cached industry jobs."""
    try:
        payload = json.loads(request.body or "{}")
    except json.JSONDecodeError:
        return JsonResponse({"error": "Invalid JSON data"}, status=400)
    try:
        simulation_id = int(payload.get("simulation_id") or 0)
    except (TypeError, ValueError):
        simulation_id = 0
    simulation = ProductionSimulation.objects.filter(
        id=simulation_id, user=request.user
    ).first()
    if simulation is None:
        return JsonResponse({"error": "simulation not found"}, status=404)
    if not bool(payload.get("opt_in")):
        return JsonResponse({"error": "tracking opt-in is required"}, status=400)

    requested_ids = []
    raw_character_ids = payload.get("character_ids", [])
    for raw_id in raw_character_ids if isinstance(raw_character_ids, list) else []:
        try:
            value = int(raw_id)
        except (TypeError, ValueError):
            continue
        if value > 0 and value not in requested_ids:
            requested_ids.append(value)

    # Never forward a character ID from the browser without proving the user
    # owns it: a token or an existing owned job row are both sufficient proof.
    owned_ids = _get_owned_character_ids(request.user)
    character_ids = [value for value in requested_ids if value in owned_ids]
    rejected_ids = [value for value in requested_ids if value not in owned_ids]
    if requested_ids and not character_ids:
        return JsonResponse(
            {"error": "no tracked character belongs to this account"}, status=403
        )

    # Reconcile against the snapshot this simulation was tracking, not whatever
    # the browser happens to post. The client may supply one only to establish
    # the snapshot on opt-in; after that the stored copy is authoritative, so a
    # tampered or stale payload cannot change what "planned" means.
    schedule, snapshot_stored_at = _get_or_store_tracking_schedule(
        simulation,
        payload.get("schedule"),
        replace=bool(payload.get("reset_anchor")),
    )
    if not schedule.get("jobs"):
        return JsonResponse(
            {
                "error": "no_tracked_schedule",
                "message": (
                    "Calculate and save a schedule before enabling live tracking."
                ),
            },
            status=409,
        )

    # The planner records offsets from the start of the plan, so tracking needs
    # an absolute anchor. Stamp it once, server-side, on the first refresh.
    anchor = _get_or_create_tracking_anchor(
        simulation, reset=bool(payload.get("reset_anchor"))
    )

    # Throttled per character. The cooldown namespace and the refresh target
    # are separate arguments: passing the character as the ESI `scope` would
    # have cooled down per character while refreshing the whole account.
    scheduled_ids = []
    cooldown_ids = []
    retry_seconds = 0
    for character_id in character_ids:
        queued_ok, remaining = request_manual_refresh(
            MANUAL_REFRESH_KIND_JOBS,
            request.user.id,
            character_id=character_id,
            force_refresh=True,
            cooldown_scope=f"tracking:{character_id}",
            priority=3,
        )
        if queued_ok:
            scheduled_ids.append(character_id)
        else:
            cooldown_ids.append(character_id)
            if remaining is not None:
                retry_seconds = max(retry_seconds, int(remaining.total_seconds()))

    jobs = IndustryJob.objects.filter(
        owner_user=request.user, character_id__in=character_ids
    )
    # Bound the candidate set to the planned window so a long-finished job with
    # the same product and run count cannot be reported as this chunk.
    window_start, window_end = planned_window(
        normalize_planned_chunks(schedule, anchor=anchor)
    )
    if window_start and window_end:
        jobs = jobs.filter(start_date__lte=window_end, end_date__gte=window_start)
    else:
        jobs = jobs.filter(end_date__gte=timezone.now() - TRACKING_FALLBACK_LOOKBACK)
    jobs = jobs.order_by("start_date")

    # Freshness of the data actually being reconciled, so the UI can say when
    # it last heard from ESI rather than only when it last recalculated.
    last_job_sync = IndustryJob.objects.filter(
        owner_user=request.user, character_id__in=character_ids
    ).aggregate(last=Max("last_updated"))["last"]

    result = reconcile_schedule_jobs(schedule, jobs, anchor=anchor)
    # Scope check without network: whether any tracked character has a token
    # carrying the industry jobs scope. Without one, live tracking is
    # unavailable (the schedule itself is untouched).
    try:
        has_jobs_scope = (
            Token.objects.filter(user=request.user, character_id__in=character_ids)
            .require_scopes([TRACKING_JOBS_SCOPE])
            .exists()
        )
    except Exception:
        logger.exception("Unable to check job scopes for user %s", request.user.id)
        has_jobs_scope = False
    freshness = tracking_freshness(last_job_sync, has_scope=has_jobs_scope)
    return JsonResponse(
        {
            "simulation_id": simulation.id,
            "tracking": result,
            "freshness": freshness,
            # Refresh cadence the client should respect for automatic refresh.
            "auto_refresh_seconds": TRACKING_AUTO_REFRESH_SECONDS,
            # 200 with a payload, matching craft_sync_owned_bpcs; nothing in
            # this codebase emits 429.
            "scheduled": bool(scheduled_ids),
            "scheduled_character_ids": scheduled_ids,
            "cooldown_character_ids": cooldown_ids,
            "retry_seconds": retry_seconds,
            "retry_minutes": (retry_seconds + 59) // 60 if retry_seconds else 0,
            "ignored_character_ids": rejected_ids,
            "snapshot_stored_at": snapshot_stored_at,
            "jobs_last_synced": (last_job_sync.isoformat() if last_job_sync else None),
        }
    )


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
def load_production_config(request):
    emit_view_analytics_event(view_name="api.load_production_config", request=request)
    """
    Load complete production configuration from database.

    Parameters:
    - simulation_id: Optional
    - blueprint_type_id: Optional (required if simulation_id not provided)
    - runs: Optional (default 1)
    """
    simulation_id_param = request.GET.get("simulation_id")
    simulation_id = None
    if simulation_id_param not in (None, "", "0"):
        try:
            simulation_id = int(simulation_id_param)
        except (TypeError, ValueError):
            return JsonResponse(
                {"error": "simulation_id must be an integer"}, status=400
            )

    blueprint_type_id = request.GET.get("blueprint_type_id")
    runs_param = request.GET.get("runs", 1)
    try:
        runs = int(runs_param)
    except (TypeError, ValueError):
        return JsonResponse(
            {"error": "runs must be an integer"},
            status=400,
        )
    if runs < 1:
        return JsonResponse(
            {"error": "runs must be >= 1"},
            status=400,
        )

    if simulation_id is None and not blueprint_type_id:
        return JsonResponse(
            {"error": "blueprint_type_id parameter required"}, status=400
        )

    try:
        simulation = None  # Load the simulation if it exists
        if simulation_id is not None:
            simulation = (
                ProductionSimulation.objects.prefetch_related(
                    "products",
                    "production_configs",
                    "blueprint_efficiencies",
                    "custom_prices",
                )
                .filter(
                    user=request.user,
                    id=simulation_id,
                )
                .first()
            )
            if simulation is None:
                return JsonResponse({"error": "simulation not found"}, status=404)
            blueprint_type_id = simulation.blueprint_type_id
            runs = int(simulation.runs or runs)
        else:
            simulation = (
                ProductionSimulation.objects.prefetch_related(
                    "products",
                    "production_configs",
                    "blueprint_efficiencies",
                    "custom_prices",
                )
                .filter(
                    user=request.user,
                    blueprint_type_id=blueprint_type_id,
                    runs=runs,
                )
                .order_by("-updated_at", "-id")
                .first()
            )

        products = []
        if simulation:
            for prod in simulation.get_products():
                products.append(
                    {
                        "blueprint_type_id": prod.blueprint_type_id,
                        "blueprint_name": prod.blueprint_name,
                        "runs": prod.runs,
                        "sort_order": prod.sort_order,
                        "product_type_id": prod.product_type_id,
                        "product_icon_url": prod.product_icon_url,
                        "blueprint_icon_url": prod.blueprint_icon_url,
                    }
                )

        if not blueprint_type_id and products:
            blueprint_type_id = products[0]["blueprint_type_id"]

        items = []  # Step 1: production/buy/useless configurations
        if simulation:
            configs = simulation.production_configs.all()
            for config in configs:
                items.append(
                    {
                        "type_id": config.item_type_id,
                        "mode": config.production_mode,
                        "quantity": config.quantity_needed,
                    }
                )

        blueprint_efficiencies = []  # Step 2: blueprint ME/TE efficiencies
        if simulation:
            efficiencies = simulation.blueprint_efficiencies.all()
            for eff in efficiencies:
                blueprint_efficiencies.append(
                    {
                        "blueprint_type_id": eff.blueprint_type_id,
                        "material_efficiency": eff.material_efficiency,
                        "time_efficiency": eff.time_efficiency,
                    }
                )

        custom_prices = []  # Step 3: custom prices
        if simulation:
            prices = simulation.custom_prices.all()
            for price in prices:
                custom_prices.append(
                    {
                        "item_type_id": price.item_type_id,
                        "unit_price": float(price.unit_price),
                        "is_sale_price": price.is_sale_price,
                    }
                )

        response_data = {
            "blueprint_type_id": int(blueprint_type_id) if blueprint_type_id else None,
            "runs": runs,
            "products": products,
            "items": items,
            "blueprint_efficiencies": blueprint_efficiencies,
            "custom_prices": custom_prices,
            "ui_state": _read_ui_state(simulation),
        }

        if simulation:  # Add simulation metadata when it exists
            response_data.update(
                {
                    "simulation_id": simulation.id,
                    "blueprint_name": simulation.blueprint_name,
                    "simulation_name": simulation.simulation_name,
                    "display_name": simulation.display_name,
                    "active_tab": simulation.active_tab,
                    "estimated_cost": float(simulation.estimated_cost),
                    "estimated_revenue": float(simulation.estimated_revenue),
                    "estimated_profit": float(simulation.estimated_profit),
                    "total_items": simulation.total_items,
                    "total_buy_items": simulation.total_buy_items,
                    "total_prod_items": simulation.total_prod_items,
                }
            )

        return JsonResponse(response_data)

    except Exception as e:
        logger.error(f"Error loading production config: {e}")
        return JsonResponse({"error": "Internal server error"}, status=500)


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["POST"])
def convert_minerals_to_compressed_ore(request):
    """
    Convert mineral requirements to optimal compressed ore purchases.

    Expects JSON body:
    {
        "minerals": [{"type_id": 34, "quantity": 1000}, ...],
        "refine_rate": 84.2
    }

    Returns:
    {
        "compressed_ores": [{"type_id": ..., "type_name": ..., "quantity": ..., "unit_price": ..., "total_cost": ...}],
        "total_cost": 12345.67,
        "excess_minerals": {"34": 50, ...},
        "error": null or error message
    }
    """
    try:
        # Local import to avoid circular dependency
        from ..services.reprocessing import (
            calculate_compressed_ore_for_minerals,
        )

        # Parse request body
        try:
            data = json.loads(request.body)
        except json.JSONDecodeError:
            return JsonResponse({"error": "Invalid JSON"}, status=400)

        minerals_list = data.get("minerals", [])
        refine_rate = data.get("refine_rate", 84.2)
        optimization_strategy = data.get("optimization_strategy", "cost")
        facility_tax_percent = data.get("facility_tax_percent", 0.0)
        reclaim_byproducts = bool(data.get("reclaim_byproducts", False))
        raw_mineral_prices = data.get("mineral_prices", {})

        if not minerals_list:
            return JsonResponse({"error": "No minerals provided"}, status=400)

        # Convert to dict format expected by the function
        mineral_requirements = {}
        for mineral in minerals_list:
            try:
                type_id = int(mineral.get("type_id", 0))
                quantity = int(mineral.get("quantity", 0))
                if type_id > 0 and quantity > 0:
                    mineral_requirements[type_id] = quantity
            except (TypeError, ValueError):
                continue

        if not mineral_requirements:
            return JsonResponse({"error": "No valid minerals provided"}, status=400)

        mineral_prices_map: dict[int, Decimal] = {}
        if isinstance(raw_mineral_prices, dict):
            for k, v in raw_mineral_prices.items():
                try:
                    mid = int(k)
                    val = Decimal(str(v or 0))
                    mineral_prices_map[mid] = val
                except (TypeError, ValueError):
                    continue

        # Check for reprocessor profile selection
        reprocessor_profile_id_raw = data.get("reprocessor_profile_id") or data.get(
            "profile_id"
        )
        reprocessor_profile = None
        yield_percent_by_type = None
        reprocessor_fee_percent = Decimal("0.00")
        if reprocessor_profile_id_raw:
            try:
                p_id = int(reprocessor_profile_id_raw)
                if p_id > 0:
                    # AA Example App
                    from indy_hub.models import ReprocessingServiceProfile

                    reprocessor_profile = (
                        ReprocessingServiceProfile.objects.filter(id=p_id)
                        .filter(
                            models.Q(user=request.user)
                            | models.Q(
                                approval_status=ReprocessingServiceProfile.ApprovalStatus.APPROVED,
                                is_available=True,
                                admin_force_unavailable=False,
                            )
                        )
                        .first()
                    )
            except (TypeError, ValueError):
                reprocessor_profile = None

        if reprocessor_profile:
            # AA Example App
            from indy_hub.models import CompressedOreCache
            from indy_hub.services.reprocessing import compute_profile_yield_for_type

            cached_ore_ids = list(
                CompressedOreCache.objects.values_list("ore_type_id", flat=True)
            )
            yield_percent_by_type = {
                tid: compute_profile_yield_for_type(reprocessor_profile, tid)
                for tid in cached_ore_ids
            }
            if reprocessor_profile.user_id != request.user.id:
                reprocessor_fee_percent = Decimal(
                    str(reprocessor_profile.margin_percent or 0)
                )

        # Perform calculation
        result = calculate_compressed_ore_for_minerals(
            mineral_requirements=mineral_requirements,
            refine_rate_percent=Decimal(str(refine_rate)),
            optimization_strategy=str(optimization_strategy),
            facility_tax_percent=Decimal(str(facility_tax_percent or 0)),
            reclaim_byproducts=reclaim_byproducts,
            mineral_prices=mineral_prices_map if mineral_prices_map else None,
            yield_percent_by_type=yield_percent_by_type,
            reprocessor_fee_percent=reprocessor_fee_percent,
        )

        # Convert Decimal values to float for JSON serialization
        json_result = {
            "compressed_ores": [
                {
                    "type_id": ore["type_id"],
                    "type_name": ore["type_name"],
                    "quantity": ore["quantity"],
                    "portion_size": ore.get("portion_size", 100),
                    "portions": ore.get("portions", 1),
                    "unit_price": float(ore["unit_price"]),
                    "total_cost": float(ore["total_cost"]),
                    "unit_volume_m3": float(ore.get("unit_volume_m3", 0.15)),
                    "total_volume_m3": float(ore.get("total_volume_m3", 0.0)),
                }
                for ore in result["compressed_ores"]
            ],
            "total_cost": float(result["total_cost"]),
            "ores_cost": float(result.get("ores_cost", result["total_cost"])),
            "facility_tax": float(result.get("facility_tax", 0.0)),
            "facility_tax_percent": float(result.get("facility_tax_percent", 0.0)),
            "reprocessor_fee": float(result.get("reprocessor_fee", 0.0)),
            "reprocessor_fee_percent": float(
                result.get("reprocessor_fee_percent", 0.0)
            ),
            "gross_cost": float(result.get("gross_cost", result["total_cost"])),
            "excess_minerals": {
                str(k): v for k, v in result["excess_minerals"].items()
            },
            "excess_minerals_details": [
                {
                    "type_id": item["type_id"],
                    "type_name": item["type_name"],
                    "quantity": item["quantity"],
                    "unit_price": float(item["unit_price"]),
                    "total_value": float(item["total_value"]),
                }
                for item in result.get("excess_minerals_details", [])
            ],
            "excess_minerals_value": float(result.get("excess_minerals_value", 0.0)),
            "net_effective_cost": float(
                result.get("net_effective_cost", result["total_cost"])
            ),
            "logistics": result.get(
                "logistics",
                {
                    "raw_minerals_volume_m3": 0.0,
                    "compressed_ore_volume_m3": 0.0,
                    "volume_saved_m3": 0.0,
                    "volume_reduction_percent": 0.0,
                },
            ),
            "optimization_strategy": result.get(
                "optimization_strategy", optimization_strategy
            ),
            "prices_estimated": result.get("prices_estimated", False),
            # Real provenance: which prices were used, how old they are, and
            # whether a refresh was queued instead of fetched inline.
            "provenance": result.get("provenance", {}),
            "error": result.get("error"),
        }

        return JsonResponse(json_result)

    except Exception as e:
        logger.error(f"Error converting minerals to compressed ore: {e}")
        return JsonResponse({"error": str(e)}, status=500)


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["GET"])
def get_reprocessor_profiles(request):
    """Return available reprocessor character profiles for the user."""
    try:
        from ..services.reprocessing import (
            get_available_reprocessor_profiles_for_user,
        )

        profiles = get_available_reprocessor_profiles_for_user(request.user)
        return JsonResponse({"profiles": profiles})
    except Exception as e:
        logger.error(f"Error fetching reprocessor profiles: {e}")
        return JsonResponse({"error": str(e), "profiles": []}, status=500)


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["GET"])
def get_character_slots(request):
    """
    Get industry slot information for user's characters.

    Returns:
    {
        "characters": [
            {
                "character_id": 12345,
                "character_name": "Character Name",
                "manufacturing_slots": 5,
                "reaction_slots": 3,
                "research_slots": 3
            },
            ...
        ]
    }
    """
    try:
        characters = []
        slot_rows = build_slot_overview_rows(request.user, refresh_skills=False)
        if slot_rows:
            for row in slot_rows:
                manufacturing = (
                    row.get("manufacturing", {}) if isinstance(row, dict) else {}
                )
                research = row.get("research", {}) if isinstance(row, dict) else {}
                reactions = row.get("reactions", {}) if isinstance(row, dict) else {}
                available_manufacturing = int(manufacturing.get("available") or 0)
                used_manufacturing = int(manufacturing.get("used") or 0)
                total_manufacturing = (
                    int(manufacturing.get("total"))
                    if manufacturing.get("total") is not None
                    else available_manufacturing + used_manufacturing
                )

                characters.append(
                    {
                        "character_id": int(row.get("character_id") or 0),
                        "character_name": row.get("name")
                        or f"Character {row.get('character_id')}",
                        "skills_missing": bool(row.get("skills_missing")),
                        "manufacturing_slots": available_manufacturing,
                        "available_manufacturing_slots": available_manufacturing,
                        "used_manufacturing_slots": used_manufacturing,
                        "total_manufacturing_slots": total_manufacturing,
                        "reaction_slots": int(reactions.get("available") or 0),
                        "research_slots": int(research.get("available") or 0),
                    }
                )
        else:
            # Fallback to raw snapshots when no cached overview is available
            snapshots = IndustrySkillSnapshot.objects.filter(
                owner_user=request.user
            ).select_related()

            for snapshot in snapshots:
                character_name = f"Character {snapshot.character_id}"
                try:
                    token = Token.objects.filter(
                        user=request.user, character_id=snapshot.character_id
                    ).first()
                    if token:
                        character_name = token.character_name
                except Exception:
                    pass

                characters.append(
                    {
                        "character_id": snapshot.character_id,
                        "character_name": character_name,
                        "skills_missing": False,
                        "manufacturing_slots": snapshot.manufacturing_slots,
                        "available_manufacturing_slots": snapshot.manufacturing_slots,
                        "used_manufacturing_slots": 0,
                        "total_manufacturing_slots": snapshot.manufacturing_slots,
                        "reaction_slots": snapshot.reaction_slots,
                        "research_slots": snapshot.research_slots,
                    }
                )

        return JsonResponse({"characters": characters})

    except Exception as e:
        logger.error(f"Error fetching character slots: {e}")
        return JsonResponse({"error": str(e)}, status=500)


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["POST"])
def calculate_import_fees(request):
    """
    Calculate import fees from Jita 4-4 to destination location.

    POST body:
    {
        "pricing_id": 1,
        "destination_location_id": 60003760,
        "total_volume_m3": 100000.0,
        "total_collateral_isk": 5000000000.0
    }

    Returns:
    {
        "freight_cost": 150000000.0,
        "route_name": "Jita <-> Destination",
        "pricing_id": 1,
        "issues": []
    }
    Or {"route_exists": false} if no route found.
    """
    try:
        data = json.loads(request.body)

        pricing_id = data.get("pricing_id")
        destination_location_id = data.get("destination_location_id")
        total_volume_m3 = data.get("total_volume_m3", 0)
        total_collateral_isk = data.get("total_collateral_isk", 0)
        line_items = data.get("line_items", [])

        if not pricing_id and not destination_location_id:
            return JsonResponse(
                {"error": "pricing_id or destination_location_id is required"},
                status=400,
            )

        # AA Example App
        from indy_hub.services.freight_fees import calculate_import_fees

        result = calculate_import_fees(
            pricing_id=pricing_id,
            destination_location_id=destination_location_id,
            total_volume_m3=total_volume_m3,
            total_collateral_isk=total_collateral_isk,
            line_items=line_items,
        )

        if result is None:
            return JsonResponse({"route_exists": False})

        return JsonResponse(
            {
                "route_exists": True,
                "freight_cost": result["freight_cost"],
                "route_name": result["route_name"],
                "pricing_id": result["pricing_id"],
                "issues": result["issues"],
                "contract_count": result["contract_count"],
                "contracts": result["contracts"],
                "max_volume_m3": result["max_volume_m3"],
                "max_collateral_isk": result["max_collateral_isk"],
                "total_volume_m3": result["total_volume_m3"],
                "total_collateral_isk": result["total_collateral_isk"],
            }
        )

    except Exception as e:
        logger.error(f"Error calculating import fees: {e}")
        return JsonResponse({"error": str(e)}, status=500)


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["POST"])
def calculate_build_schedule(request):
    """
    Calculate optimized build schedule with time estimates and slot assignments.

    Expects JSON body:
    {
        "jobs": [
            {
                "item_type_id": 123,
                "item_name": "Tritanium",
                "blueprint_type_id": 124,
                "quantity_needed": 1000,
                "quantity_per_run": 100,
                "material_efficiency": 10,
                "time_efficiency": 20
            },
            ...
        ],
        "slots": [
            {
                "character_id": 12345,
                "character_name": "Character Name",
                "max_concurrent_jobs": 1
            },
            ...
        ],
        "structure_time_bonus": 0.25,  # 25% reduction (Sotiyo)
        "rig_time_bonus": 0.20,  # 20% reduction (T2 rig)
        "skill_industry": 5,
        "skill_advanced_industry": 5
    }

    Returns:
    {
        "schedule": {
            "total_sequential_time_seconds": 12345,
            "total_parallel_time_seconds": 5678,
            "total_sequential_time_formatted": "3h 25m 45s",
            "total_parallel_time_formatted": "1h 34m 38s",
            "time_saved_seconds": 6667,
            "time_saved_formatted": "1h 51m 7s",
            "efficiency_percent": 54.1,
            "jobs": [...],
            "slots": [...],
            "critical_path": [123, 456, 789],
            "recommendations": [...]
        },
        "error": null or error message
    }
    """
    try:
        from ..services.build_scheduler import (
            IndustrySlot,
            ManufacturingJob,
            build_dependency_tree,
            calculate_manufacturing_time,
            calculate_schedule_for_mode,
            get_base_manufacturing_time,
            get_blueprint_skill_requirements,
        )

        # Parse request body
        try:
            data = json.loads(request.body)
        except json.JSONDecodeError:
            return JsonResponse({"error": "Invalid JSON"}, status=400)

        jobs_data = data.get("jobs", [])
        slots_data = data.get("slots", [])

        if not jobs_data and data.get("products"):
            from ..services.craft_materials import build_multi_product_materials_tree

            products_manifest = data.get("products", [])
            me_te_map = data.get("me_te_map", {})
            tree_data = build_multi_product_materials_tree(
                products_manifest,
                me_te_map=me_te_map,
                structure_bonus=float(data.get("structure_time_bonus", 0.0)),
                rig_bonus=float(data.get("rig_time_bonus", 0.0)),
            )
            jobs_data = []
            for prod in tree_data.get("products", []):
                prod_type_id = int(prod.get("product_type_id") or 0)
                bp_type_id = int(prod.get("blueprint_type_id") or 0)
                runs = int(prod.get("runs") or 1)
                final_qty = int(prod.get("final_product_qty") or runs)
                produced_per_run = int(prod.get("produced_per_run") or 1)
                if prod_type_id > 0 and bp_type_id > 0:
                    jobs_data.append(
                        {
                            "item_type_id": prod_type_id,
                            "item_name": prod.get("name", f"Product {prod_type_id}"),
                            "blueprint_type_id": bp_type_id,
                            "quantity_needed": final_qty,
                            "quantity_per_run": produced_per_run,
                            "material_efficiency": int(prod.get("me") or 0),
                            "time_efficiency": int(prod.get("te") or 0),
                            "is_final_product": True,
                        }
                    )
            for mat in tree_data.get("consolidated_materials", []):
                if mat.get("is_craftable"):
                    mat_type_id = int(mat.get("type_id") or 0)
                    sub_bp_id = int(mat.get("sub_blueprint_type_id") or 0)
                    needed_qty = int(mat.get("quantity") or 0)
                    produced_per_cycle = int(mat.get("produced_per_cycle") or 1)
                    sub_me = int(me_te_map.get(sub_bp_id, {}).get("me", 0))
                    sub_te = int(me_te_map.get(sub_bp_id, {}).get("te", 0))
                    if mat_type_id > 0 and sub_bp_id > 0 and needed_qty > 0:
                        jobs_data.append(
                            {
                                "item_type_id": mat_type_id,
                                "item_name": mat.get(
                                    "type_name", f"Item {mat_type_id}"
                                ),
                                "blueprint_type_id": sub_bp_id,
                                "quantity_needed": needed_qty,
                                "quantity_per_run": produced_per_cycle,
                                "material_efficiency": sub_me,
                                "time_efficiency": sub_te,
                                "is_final_product": False,
                                "parent_product_type_ids": mat.get(
                                    "used_by_products", []
                                ),
                            }
                        )

        if not jobs_data:
            return JsonResponse({"error": "No jobs provided"}, status=400)

        if not slots_data:
            return JsonResponse({"error": "No slots provided"}, status=400)

        # Extract build environment parameters
        structure_time_bonus = float(data.get("structure_time_bonus", 0.0))
        rig_time_bonus = float(data.get("rig_time_bonus", 0.0))
        skill_industry = int(data.get("skill_industry", 5))
        skill_advanced_industry = int(data.get("skill_advanced_industry", 5))
        schedule_mode = str(data.get("schedule_mode", "fastest") or "fastest")
        final_product_type_id = int(data.get("final_product_type_id", 0) or 0) or None
        final_product_type_ids_raw = data.get("final_product_type_ids", [])
        final_product_type_ids = [
            int(pid)
            for pid in (
                final_product_type_ids_raw
                if isinstance(final_product_type_ids_raw, list)
                else []
            )
            if int(pid or 0) > 0
        ]
        if (
            final_product_type_id
            and final_product_type_id not in final_product_type_ids
        ):
            final_product_type_ids.insert(0, final_product_type_id)

        final_assembly_priority = str(
            data.get(
                "final_assembly_priority",
                data.get("assembly_mode", "parallel"),
            )
            or "parallel"
        )
        product_priorities_raw = data.get("product_priorities", [])
        product_priorities = [
            int(pid)
            for pid in (
                product_priorities_raw
                if isinstance(product_priorities_raw, list)
                else []
            )
            if int(pid or 0) > 0
        ]

        component_target_days = float(data.get("component_target_days", 0) or 0)
        component_target_time_seconds = (
            max(0, ceil(component_target_days * 86400))
            if component_target_days > 0
            else None
        )

        selected_character_ids = []
        for slot_data in slots_data:
            try:
                character_id = int(slot_data.get("character_id", 0))
                slot_capacity = int(
                    slot_data.get(
                        "available_slots",
                        slot_data.get("max_concurrent_jobs", 1),
                    )
                )
            except (TypeError, ValueError):
                continue
            if character_id > 0 and slot_capacity > 0:
                selected_character_ids.append(character_id)
        character_skill_levels = _get_schedule_character_skill_levels(
            request.user,
            selected_character_ids,
        )

        # Build dependency tree
        dependencies = build_dependency_tree(jobs_data)

        # Create ManufacturingJob objects
        original_jobs = []
        for job_data in jobs_data:
            try:
                item_type_id = int(job_data.get("item_type_id", 0))
                blueprint_type_id = int(job_data.get("blueprint_type_id", 0))
                quantity_needed = int(job_data.get("quantity_needed", 0))
                quantity_per_run = int(job_data.get("quantity_per_run", 1))
                me = int(job_data.get("material_efficiency", 0))
                te = int(job_data.get("time_efficiency", 0))

                if item_type_id <= 0 or quantity_needed <= 0:
                    continue

                # Calculate runs required
                runs_required = ceil(quantity_needed / max(quantity_per_run, 1))

                # Get base manufacturing time and detect activity type
                base_time, activity_id = get_base_manufacturing_time(blueprint_type_id)
                required_skills = [
                    {
                        "skill_type_id": skill_type_id,
                        "level": level,
                        "skill_name": skill_name,
                    }
                    for skill_type_id, level, skill_name in get_blueprint_skill_requirements(
                        blueprint_type_id,
                        activity_id,
                    )
                ]

                if base_time == 0:
                    # Fallback: estimate based on quantity if no time data
                    base_time = max(60, quantity_needed * 10)  # Rough estimate

                # Calculate adjusted time per run
                adjusted_time = calculate_manufacturing_time(
                    base_time_seconds=base_time,
                    time_efficiency=te,
                    structure_bonus=structure_time_bonus,
                    rig_bonus=rig_time_bonus,
                    skill_industry=skill_industry,
                    skill_advanced_industry=skill_advanced_industry,
                )

                is_final_product = bool(
                    job_data.get("is_final_product", False)
                    or (item_type_id in final_product_type_ids)
                )
                parent_product_type_ids = [
                    int(pid)
                    for pid in job_data.get("parent_product_type_ids", [])
                    if int(pid or 0) > 0
                ]

                job = ManufacturingJob(
                    job_id=0,
                    item_type_id=item_type_id,
                    item_name=job_data.get("item_name", f"Item {item_type_id}"),
                    blueprint_type_id=blueprint_type_id,
                    quantity_needed=quantity_needed,
                    quantity_per_run=quantity_per_run,
                    runs_required=runs_required,
                    base_time_seconds=base_time,
                    adjusted_time_seconds=adjusted_time,
                    total_time_seconds=adjusted_time * runs_required,
                    activity_id=activity_id,
                    material_efficiency=me,
                    time_efficiency=te,
                    dependencies=dependencies.get(item_type_id, []),
                    required_skills=required_skills,
                    is_final_product=is_final_product,
                    parent_product_type_ids=parent_product_type_ids,
                )

                original_jobs.append(job)

            except (TypeError, ValueError) as e:
                logger.warning(f"Skipping invalid job data: {e}")
                continue

        if not original_jobs:
            return JsonResponse({"error": "No valid jobs to schedule"}, status=400)

        # Expand each character's available lane count into schedulable slots
        slots = []
        next_slot_id = 0
        for slot_data in slots_data:
            try:
                character_id = int(slot_data.get("character_id", 0))
                character_name = slot_data.get("character_name", "Unknown Character")
                slot_capacity = int(
                    slot_data.get(
                        "available_slots",
                        slot_data.get("max_concurrent_jobs", 1),
                    )
                )
                if character_id <= 0 or slot_capacity <= 0:
                    continue

                for lane_index in range(slot_capacity):
                    slot_name = (
                        f"{character_name} #{lane_index + 1}"
                        if slot_capacity > 1
                        else character_name
                    )
                    slots.append(
                        IndustrySlot(
                            slot_id=next_slot_id,
                            character_id=character_id,
                            character_name=character_name,
                            slot_name=slot_name,
                            max_concurrent_jobs=1,
                            skill_levels=character_skill_levels.get(character_id, {}),
                        )
                    )
                    next_slot_id += 1
            except (TypeError, ValueError) as e:
                logger.warning(f"Skipping invalid slot data: {e}")
                continue

        if not slots:
            return JsonResponse({"error": "No valid slots to schedule"}, status=400)

        # Calculate optimized schedule
        try:
            schedule = calculate_schedule_for_mode(
                original_jobs,
                slots,
                schedule_mode=schedule_mode,
                final_product_item_type_id=final_product_type_id,
                final_product_item_type_ids=final_product_type_ids,
                final_assembly_priority=final_assembly_priority,
                product_priorities=product_priorities,
                component_target_time_seconds=component_target_time_seconds,
            )
        except ValueError as exc:
            return JsonResponse({"error": str(exc)}, status=400)

        # Convert to JSON-serializable format
        result = {
            "schedule": schedule.to_dict(),
            "error": None,
        }

        return JsonResponse(result)

    except Exception as e:
        logger.error(f"Error calculating build schedule: {e}", exc_info=True)
        return JsonResponse({"error": str(e)}, status=500)


@indy_hub_access_required
@indy_hub_permission_required("can_access_indy_hub")
@login_required
@require_http_methods(["GET"])
def search_blueprints(request):
    """
    Search craftable blueprints by name or type_id for autocomplete in the product basket.
    Query parameter: q, limit
    """
    query = request.GET.get("q", "").strip()
    try:
        limit = min(max(1, int(request.GET.get("limit", 20))), 50)
    except (TypeError, ValueError):
        limit = 20

    if not query or len(query) < 2:
        return JsonResponse({"results": []})

    sql = """
        SELECT DISTINCT t.id, t.name, p.product_eve_type_id, t2.name
        FROM eve_sde_itemtype t
        JOIN indy_hub_sdeindustryactivityproduct p ON t.id = p.eve_type_id
        LEFT JOIN eve_sde_itemtype t2 ON p.product_eve_type_id = t2.id
        WHERE t.published = 1 AND p.activity_id IN (1, 9, 11)
            AND (t.name LIKE %s OR t.id LIKE %s OR t2.name LIKE %s)
        ORDER BY t.name ASC
        LIMIT %s
    """
    params = [f"%{query}%", f"%{query}%", f"%{query}%", limit]
    results = []
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql, params)
            for row in cursor.fetchall():
                bp_id = int(row[0])
                bp_name = str(row[1])
                prod_id = int(row[2]) if row[2] else bp_id
                prod_name = (
                    str(row[3])
                    if row[3]
                    else bp_name.replace(" Blueprint", "").replace(
                        " Reaction Formula", ""
                    )
                )
                results.append(
                    {
                        "blueprint_type_id": bp_id,
                        "blueprint_name": bp_name,
                        "product_type_id": prod_id,
                        "product_name": prod_name,
                        "blueprint_icon_url": f"https://images.evetech.net/types/{bp_id}/bp?size=64",
                        "product_icon_url": (
                            f"https://images.evetech.net/types/{prod_id}/icon?size=64"
                            if prod_id
                            else f"https://images.evetech.net/types/{bp_id}/bp?size=64"
                        ),
                    }
                )
    except Exception as e:
        logger.error(f"Error in search_blueprints: {e}")
        return JsonResponse({"error": "Failed to search blueprints"}, status=500)

    return JsonResponse({"results": results})
