"""
Buyback Celery tasks for stock sync, pricing, and payment verification.
"""

# Standard Library
from datetime import timedelta
from decimal import Decimal

# Third Party
from celery import shared_task

# Django
from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.db import transaction
from django.db.models import Max
from django.utils import timezone

# Alliance Auth
from allianceauth.services.hooks import get_extension_logger
from esi.models import Token

try:  # Optional dependency.
    # Third Party
    from corptools.models import CorporationWalletDivision
except Exception:  # pragma: no cover - Corptools not installed/enabled.
    CorporationWalletDivision = None

try:
    try:
        # Alliance Auth
        from esi.decorators import rate_limit_retry_task
    except ImportError:  # pragma: no cover - older django-esi

        def rate_limit_retry_task(func):
            return func

except ImportError:  # pragma: no cover - older django-esi

    def rate_limit_retry_task(func):
        return func


# AA Example App
from indy_hub.models import (
    CachedCharacterAsset,
    MaterialExchangeConfig,
    MaterialExchangeDailySnapshot,
    MaterialExchangeSettings,
    MaterialExchangeStock,
)
from indy_hub.services.asset_cache import (
    asset_chain_has_context,
    build_asset_index_by_item_id,
    force_refresh_corp_assets,
    get_corp_assets_cached,
    get_office_folder_item_id_from_assets,
    make_managed_hangar_location_id,
    resolve_asset_root_location_id,
    resolve_structure_names,
)
from indy_hub.services.esi_client import (
    ESIClientError,
    ESIForbiddenError,
    ESIRateLimitError,
    ESITokenError,
    get_retry_after_seconds,
    shared_client,
)
from indy_hub.utils.analytics import emit_analytics_event
from indy_hub.utils.eve import get_type_name

logger = get_extension_logger(__name__)


# Bump these when a deployment changes how caches are normalized/derived.
# This lets pages trigger a one-time refresh for already-cached data.
# Bump when cached user-asset semantics used by sell UI change.
ME_USER_ASSETS_CACHE_VERSION = 3
ME_STOCK_SYNC_CACHE_VERSION = 2
ESI_DOWN_COOLDOWN_SECONDS = 5 * 60

# Long TTL: we want this to survive normal operation, but it's OK if cache clears.
_ME_CACHE_VERSION_TTL_SECONDS = 90 * 24 * 60 * 60


def me_user_assets_cache_version_key(user_id: int) -> str:
    return f"indy_hub:material_exchange:user_assets_cache_version:{int(user_id)}"


def me_stock_sync_cache_version_key(corporation_id: int) -> str:
    return f"indy_hub:material_exchange:stock_sync_cache_version:{int(corporation_id)}"


def me_sell_assets_esi_cooldown_key(user_id: int) -> str:
    return f"indy_hub:material_exchange:esi_down:sell_assets:{int(user_id)}"


def me_buy_stock_esi_cooldown_key(corporation_id: int) -> str:
    return f"indy_hub:material_exchange:esi_down:buy_stock:{int(corporation_id)}"


def _set_esi_cooldown(cache_key: str, *, cooldown_seconds: int) -> float:
    retry_at = timezone.now() + timedelta(seconds=int(cooldown_seconds))
    cache.set(cache_key, retry_at.timestamp(), int(cooldown_seconds))
    return retry_at.timestamp()


def _me_sell_assets_progress_key(user_id: int) -> str:
    return f"indy_hub:material_exchange:sell_assets_refresh:{int(user_id)}"


@shared_task(
    bind=True,
    autoretry_for=(Exception,),
    retry_kwargs={"max_retries": 3, "countdown": 5},
    rate_limit="100/m",
    time_limit=300,
    soft_time_limit=280,
)
@rate_limit_retry_task
def refresh_corp_assets_cached(
    self, corporation_id: int, director_character_id: int | None = None
) -> None:
    """Refresh corp assets cache and structure names for a given corporation.

    Uses the director_character_id (if provided) for all ESI calls.
    This ensures all operations use a single character with consistent scopes.

    Sends progress updates via task.update_state() so clients can track progress.
    """
    # Third Party
    from celery import current_task

    # AA Example App
    from indy_hub.models import CachedCorporationAsset
    from indy_hub.services.asset_cache import resolve_structure_names

    try:
        logger.info(
            "Refreshing corp assets for corporation %s with character %s",
            corporation_id,
            director_character_id,
        )

        # Update progress: Starting assets refresh
        if current_task:
            current_task.update_state(
                state="PROGRESS",
                meta={
                    "current": 0,
                    "total": 1,
                    "status": "Refreshing corporation assets...",
                },
            )

        # Refresh corp assets using the provided director character
        force_refresh_corp_assets(int(corporation_id))
        logger.info(
            "Successfully refreshed corp assets for corporation %s", corporation_id
        )

        # Get all structure IDs from the refreshed corp assets
        # Only include locations that have "structure" location flags
        # (These indicate actual stations/citadels, not ships or containers)
        resolvable_structure_flags = {
            # Station/Citadel service areas
            "OfficeFolder",  # NPC and player corporation office
            "StructureFuel",  # Citadel fuel bay
            "MoonMaterialBay",  # Moon mining facility material bay
            "QuantumCoreRoom",  # Upwell citadel quantum core room
            "ServiceSlot0",  # Service slot (appears in citadels)
            # Delivery/Contract bays
            "CorpDeliveries",  # Corporate delivery hangar
        }

        structure_ids = list(
            CachedCorporationAsset.objects.filter(
                corporation_id=int(corporation_id),
                location_flag__in=resolvable_structure_flags,
            )
            .values_list("location_id", flat=True)
            .distinct()
        )

        if structure_ids:
            total_structures = len(structure_ids)
            logger.info(
                "Resolving %s unique structure names for corporation %s",
                total_structures,
                corporation_id,
            )

            # Update progress: Starting structure resolution
            if current_task:
                current_task.update_state(
                    state="PROGRESS",
                    meta={
                        "current": 0,
                        "total": total_structures,
                        "status": f"Resolving {total_structures} structure names...",
                    },
                )

            # Use the director character for structure lookups
            # This will try /universe/structures/{id} with the character's token
            # Then fallback to /universe/names/ for any unresolved structures
            resolve_structure_names(
                structure_ids,
                character_id=(
                    int(director_character_id) if director_character_id else None
                ),
                corporation_id=int(corporation_id),
                task=current_task,  # Pass task for progress updates
                schedule_async=True,
            )
            logger.info(
                "Successfully resolved structure names for corporation %s",
                corporation_id,
            )

            # Final progress update
            if current_task:
                current_task.update_state(
                    state="PROGRESS",
                    meta={
                        "current": total_structures,
                        "total": total_structures,
                        "status": "Complete!",
                    },
                )

        emit_analytics_event(
            task="material_exchange.refresh_corp_assets_cached",
            label="success",
            result="success",
        )

    except Exception as exc:
        logger.exception(
            "Failed to refresh corp assets/structures for corporation %s: %s",
            corporation_id,
            exc,
        )
        emit_analytics_event(
            task="material_exchange.refresh_corp_assets_cached",
            label="failed",
            result="error",
        )
        raise


@shared_task(
    bind=True,
    autoretry_for=(Exception,),
    retry_kwargs={"max_retries": 3, "countdown": 5},
    rate_limit="100/m",
    time_limit=300,
    soft_time_limit=280,
)
@rate_limit_retry_task
def refresh_material_exchange_sell_user_assets(self, user_id: int) -> None:
    """Refresh CachedCharacterAsset for all of a user's characters, tracking progress.

    Progress is stored in the Django cache and consumed by the sell page.
    """

    logger.info("Starting asset refresh task for user %s", user_id)

    progress_key = _me_sell_assets_progress_key(int(user_id))
    ttl_seconds = 10 * 60
    cached_state = cache.get(progress_key) or {}
    started_at = cached_state.get("started_at") or timezone.now().timestamp()

    def _set_progress(**fields) -> None:
        if "started_at" not in fields:
            fields["started_at"] = started_at
        if "last_progress_at" not in fields:
            fields["last_progress_at"] = timezone.now().timestamp()
        cache.set(progress_key, fields, ttl_seconds)

    UserModel = get_user_model()

    try:
        user = UserModel.objects.get(pk=int(user_id))
    except Exception:
        _set_progress(
            running=False,
            finished=True,
            error="user_not_found",
            total=0,
            done=0,
        )
        return

    # Progress should reflect *all* of the user's characters.
    try:
        # Alliance Auth
        from allianceauth.authentication.models import CharacterOwnership

        character_ids = list(
            CharacterOwnership.objects.filter(user=user)
            .values_list("character__character_id", flat=True)
            .distinct()
        )
        character_ids = [int(cid) for cid in character_ids if cid]
    except Exception:
        character_ids = []

    total = int(len(character_ids))
    _set_progress(
        running=True,
        finished=False,
        error=None,
        total=total,
        done=0,
        failed=0,
    )

    if total <= 0:
        _set_progress(
            running=False,
            finished=True,
            error="no_characters",
            total=0,
            done=0,
            failed=0,
        )
        return

    now = timezone.now()

    done = 0
    failed = 0
    all_rows: list[CachedCharacterAsset] = []
    structure_ids_by_character: dict[int, set[int]] = {}

    for character_id in character_ids:
        if not character_id:
            failed += 1
            done += 1
            _set_progress(
                running=True,
                finished=False,
                error=None,
                total=total,
                done=done,
                failed=failed,
            )
            continue

        try:
            # Only use a token actually owned by this user.
            # Otherwise Token.get_token() could (in edge cases) resolve a token from
            # another user that happens to have the same character_id.
            token_qs = Token.objects.filter(
                user=user, character_id=int(character_id)
            ).require_scopes(["esi-assets.read_assets.v1"])
            if hasattr(token_qs, "require_valid"):
                token_qs = token_qs.require_valid()
            if not token_qs.exists():
                done += 1
                _set_progress(
                    running=True,
                    finished=False,
                    error=None,
                    total=total,
                    done=done,
                    failed=failed,
                )
                continue

            assets = shared_client.fetch_character_assets(
                character_id=int(character_id),
            )
        except ESIRateLimitError as exc:
            delay = get_retry_after_seconds(exc)
            logger.warning(
                "ESI rate limit hit while refreshing assets for character %s; retrying in %ss: %s",
                character_id,
                delay,
                exc,
            )
            refresh_material_exchange_sell_user_assets.apply_async(
                args=(int(user_id),),
                countdown=delay,
            )
            return
        except ESIClientError as exc:
            status_code = getattr(exc, "status_code", None)
            if status_code and int(status_code) >= 500:
                retry_at = _set_esi_cooldown(
                    me_sell_assets_esi_cooldown_key(int(user_id)),
                    cooldown_seconds=ESI_DOWN_COOLDOWN_SECONDS,
                )
                _set_progress(
                    running=False,
                    finished=True,
                    error="esi_down",
                    total=total,
                    done=done,
                    failed=failed,
                    retry_at=retry_at,
                )
                return
            failed += 1
            done += 1
            _set_progress(
                running=True,
                finished=False,
                error=None,
                total=total,
                done=done,
                failed=failed,
            )
            continue
        except (ESITokenError, ESIForbiddenError):
            failed += 1
            done += 1
            _set_progress(
                running=True,
                finished=False,
                error=None,
                total=total,
                done=done,
                failed=failed,
            )
            continue

        parent_item_ids: set[int] = set()
        for asset in assets or []:
            try:
                parent_item_id = int(asset.get("location_id") or 0)
            except (TypeError, ValueError):
                continue
            if parent_item_id > 0:
                parent_item_ids.add(parent_item_id)

        named_item_ids: list[int] = []
        for asset in assets or []:
            if not asset.get("is_singleton"):
                continue
            try:
                named_item_id = int(asset.get("item_id") or 0)
            except (TypeError, ValueError):
                continue
            if named_item_id > 0 and named_item_id in parent_item_ids:
                named_item_ids.append(named_item_id)

        asset_name_map: dict[int, str] = {}
        if named_item_ids:
            try:
                asset_name_map = shared_client.fetch_character_asset_names(
                    character_id=int(character_id),
                    item_ids=named_item_ids,
                )
            except (
                ESITokenError,
                ESIRateLimitError,
                ESIForbiddenError,
                ESIClientError,
            ) as exc:
                logger.debug(
                    "Failed to load asset names for character %s: %s",
                    character_id,
                    exc,
                )

        index_by_item_id = build_asset_index_by_item_id(assets or [])

        character_structure_ids = structure_ids_by_character.setdefault(
            int(character_id),
            set(),
        )

        rows: list[CachedCharacterAsset] = []
        for asset in assets or []:
            item_id = asset.get("item_id")
            try:
                item_id_int = int(item_id) if item_id is not None else None
            except (TypeError, ValueError):
                item_id_int = None

            try:
                raw_location_id = int(asset.get("location_id", 0) or 0)
            except (TypeError, ValueError):
                raw_location_id = None

            set_name = ""
            if item_id_int and item_id_int > 0:
                set_name = str(asset_name_map.get(item_id_int) or "").strip()

            resolved_location_id = resolve_asset_root_location_id(
                asset, index_by_item_id
            )
            if resolved_location_id is None:
                resolved_location_id = int(asset.get("location_id", 0) or 0)

            rows.append(
                CachedCharacterAsset(
                    user=user,
                    character_id=int(character_id),
                    item_id=item_id_int,
                    raw_location_id=raw_location_id,
                    location_id=int(resolved_location_id),
                    location_flag=str(asset.get("location_flag", "") or ""),
                    type_id=int(asset.get("type_id", 0) or 0),
                    set_name=set_name,
                    quantity=int(asset.get("quantity", 0) or 0),
                    is_singleton=bool(asset.get("is_singleton", False)),
                    is_blueprint=bool(asset.get("is_blueprint", False)),
                    synced_at=now,
                )
            )

            location_flag = str(asset.get("location_flag", "") or "")
            if "hangar" in location_flag.lower():
                # Best-effort cache warming: if the user has the structures scope,
                # resolve any station/structure ids we encounter for hangar assets.
                # This helps downstream pages show proper location names.
                if resolved_location_id:
                    character_structure_ids.add(int(resolved_location_id))

        if rows:
            all_rows.extend(rows)

        done += 1
        _set_progress(
            running=True,
            finished=False,
            error=None,
            total=total,
            done=done,
            failed=failed,
        )

    _set_progress(
        running=False,
        finished=True,
        error=None,
        total=total,
        done=done,
        failed=failed,
    )

    # Only replace cached rows if we managed to fetch at least some assets.
    # This prevents the sell page from losing previously cached data when ESI is down
    # or when all characters are missing the required scope.
    if not all_rows:
        _set_progress(
            running=False,
            finished=True,
            error="no_assets_fetched",
            total=total,
            done=done,
            failed=failed,
        )
        return

    with transaction.atomic():
        CachedCharacterAsset.objects.filter(user=user).delete()
        CachedCharacterAsset.objects.bulk_create(all_rows, batch_size=1000)

    # Warm structure/station names after updating the cache.
    # Do not fail the refresh if name resolution is forbidden or errors.
    for character_id, structure_ids in structure_ids_by_character.items():
        if not structure_ids:
            continue
        try:
            resolve_structure_names(
                list(structure_ids),
                character_id=int(character_id),
                user=user,
                schedule_async=True,
            )
        except Exception as exc:
            logger.info(
                "Skipping structure name resolution for user=%s character=%s: %s",
                user.id,
                character_id,
                exc,
            )

    cache.set(
        me_user_assets_cache_version_key(int(user.id)),
        int(ME_USER_ASSETS_CACHE_VERSION),
        _ME_CACHE_VERSION_TTL_SECONDS,
    )

    logger.info(
        "Successfully refreshed %s character assets for user %s",
        len(all_rows),
        user.id,
    )
    emit_analytics_event(
        task="material_exchange.refresh_sell_user_assets",
        label="success",
        result="success",
    )


def _me_buy_stock_refresh_progress_key(corporation_id: int) -> str:
    return f"indy_hub:material_exchange:buy_stock_refresh:{int(corporation_id)}"


def _refresh_buy_browse_snapshot_cache_for_config(
    config: MaterialExchangeConfig,
) -> None:
    if not config or int(getattr(config, "pk", 0) or 0) <= 0:
        return

    try:
        from ..views.material_exchange import (
            rebuild_material_exchange_buy_browse_snapshot_cache,
        )

        rebuild_material_exchange_buy_browse_snapshot_cache(config=config)
    except Exception as exc:
        logger.warning(
            "Failed to rebuild buy browse snapshot cache for config %s: %s",
            getattr(config, "pk", None),
            exc,
        )


def _refresh_buy_browse_snapshot_cache_for_config_ids(
    config_ids: list[int] | set[int] | tuple[int, ...],
) -> None:
    cleaned_config_ids = sorted(
        {int(config_id) for config_id in (config_ids or []) if int(config_id) > 0}
    )
    if not cleaned_config_ids:
        return

    config_by_id = {
        int(config.id): config
        for config in MaterialExchangeConfig.objects.filter(id__in=cleaned_config_ids)
    }
    for config_id in cleaned_config_ids:
        config = config_by_id.get(int(config_id))
        if config is not None:
            _refresh_buy_browse_snapshot_cache_for_config(config)


@shared_task(
    autoretry_for=(Exception,),
    retry_kwargs={"max_retries": 3, "countdown": 5},
    rate_limit="100/m",
    time_limit=300,
    soft_time_limit=280,
)
def refresh_material_exchange_buy_stock(corporation_id: int) -> None:
    """Refresh corporation assets and update Buyback stock for buy page.

    Progress is stored in the Django cache and consumed by the buy page.
    """
    logger.info("Starting buy stock refresh task for corporation %s", corporation_id)

    progress_key = _me_buy_stock_refresh_progress_key(int(corporation_id))
    ttl_seconds = 10 * 60

    try:
        # Fetch fresh corp assets from ESI
        logger.info("Fetching corporation assets from ESI for %s", corporation_id)
        force_refresh_corp_assets(int(corporation_id))

        # Now sync the buyback stock based on fresh corp assets
        logger.info("Syncing Buyback stock from refreshed corp assets")
        _sync_stock_impl()

        cache.set(
            progress_key,
            {
                "running": False,
                "finished": True,
                "error": None,
                "last_refresh": timezone.now().isoformat(),
            },
            ttl_seconds,
        )
        emit_analytics_event(
            task="material_exchange.refresh_buy_stock",
            label="success",
            result="success",
        )
    except ESIRateLimitError as exc:
        delay = get_retry_after_seconds(exc)
        logger.warning(
            "ESI rate limit hit while refreshing buy stock for corporation %s; retrying in %ss: %s",
            corporation_id,
            delay,
            exc,
        )
        refresh_material_exchange_buy_stock.apply_async(
            args=(int(corporation_id),),
            countdown=delay,
        )
        cache.set(
            progress_key,
            {
                "running": False,
                "finished": True,
                "error": "rate_limited",
                "retry_after_seconds": delay,
            },
            ttl_seconds,
        )
    except ESIClientError as exc:
        status_code = getattr(exc, "status_code", None)
        if status_code and int(status_code) >= 500:
            retry_at = _set_esi_cooldown(
                me_buy_stock_esi_cooldown_key(int(corporation_id)),
                cooldown_seconds=ESI_DOWN_COOLDOWN_SECONDS,
            )
            cache.set(
                progress_key,
                {
                    "running": False,
                    "finished": True,
                    "error": "esi_down",
                    "retry_at": retry_at,
                },
                ttl_seconds,
            )
            return
        logger.exception(
            "Failed to refresh buy stock for corporation %s: %s",
            corporation_id,
            exc,
        )
        cache.set(
            progress_key,
            {
                "running": False,
                "finished": True,
                "error": "refresh_failed",
            },
            ttl_seconds,
        )
    except Exception as exc:
        logger.exception(
            "Failed to refresh buy stock for corporation %s: %s",
            corporation_id,
            exc,
        )
        cache.set(
            progress_key,
            {
                "running": False,
                "finished": True,
                "error": "refresh_failed",
            },
            ttl_seconds,
        )
        emit_analytics_event(
            task="material_exchange.refresh_buy_stock",
            label="failed",
            result="error",
        )


def _normalize_snapshot_asset_quantity(raw_asset: dict) -> int:
    """Normalize corp-asset quantities using stock-sync semantics."""

    try:
        quantity = int(raw_asset.get("quantity", 0) or 0)
    except (TypeError, ValueError):
        quantity = 0
    if quantity <= 0:
        quantity = 1 if raw_asset.get("is_singleton") else 0
    return max(int(quantity), 0)


def _get_snapshot_scoped_corp_assets(
    *,
    config: MaterialExchangeConfig,
    corp_assets: list[dict] | None = None,
) -> list[dict]:
    """Return cached corp assets matched to a config's buy locations/division."""

    if corp_assets is None:
        try:
            corp_assets, _scope_missing = get_corp_assets_cached(
                int(config.corporation_id),
                allow_refresh=False,
            )
        except Exception:
            return []
    if not corp_assets:
        return []

    try:
        target_structure_ids = [
            int(sid) for sid in config.get_buy_structure_ids() or []
        ]
    except Exception:
        target_structure_ids = []
    if not target_structure_ids:
        return []

    hangar_flag_map = {
        1: "CorpSAG1",
        2: "CorpSAG2",
        3: "CorpSAG3",
        4: "CorpSAG4",
        5: "CorpSAG5",
        6: "CorpSAG6",
        7: "CorpSAG7",
    }
    target_flag = hangar_flag_map.get(int(getattr(config, "hangar_division", 0) or 0))
    if not target_flag:
        return []

    effective_location_ids: list[int] = []
    context_to_structure_ids: dict[int, set[int]] = {}
    hangar_fallback_context_ids: set[int] = set()
    for structure_id in target_structure_ids:
        structure_id_int = int(structure_id)
        office_folder_item_id = get_office_folder_item_id_from_assets(
            corp_assets,
            structure_id=structure_id_int,
        )
        candidate_context_ids: list[int] = [structure_id_int]
        if office_folder_item_id is not None:
            office_folder_item_id_int = int(office_folder_item_id)
            candidate_context_ids.append(office_folder_item_id_int)
            candidate_context_ids.append(
                make_managed_hangar_location_id(
                    office_folder_item_id_int,
                    int(config.hangar_division),
                )
            )
        else:
            hangar_fallback_context_ids.add(structure_id_int)

        for context_id in candidate_context_ids:
            context_id_int = int(context_id)
            if context_id_int not in effective_location_ids:
                effective_location_ids.append(context_id_int)
            context_to_structure_ids.setdefault(context_id_int, set()).add(
                structure_id_int
            )

    index_by_item_id = build_asset_index_by_item_id(corp_assets or [])

    def _asset_chain_contains_location(asset_row: dict, location_id: int) -> bool:
        current = asset_row
        seen: set[int] = set()
        target_id = int(location_id)
        for _ in range(25):
            try:
                current_location_id = int(current.get("location_id", 0) or 0)
            except (TypeError, ValueError):
                return False
            if current_location_id == target_id:
                return True
            parent = index_by_item_id.get(current_location_id)
            if not parent:
                return False
            if current_location_id in seen:
                return False
            seen.add(current_location_id)
            current = parent
        return False

    scoped_assets: list[dict] = []
    for raw_asset in corp_assets or []:
        matches_any_location = False
        matched_structure_ids: set[int] = set()
        for location_id in effective_location_ids:
            location_id_int = int(location_id)
            if location_id_int < 0:
                matched = _asset_chain_contains_location(raw_asset, location_id_int)
            else:
                matched = asset_chain_has_context(
                    raw_asset,
                    index_by_item_id,
                    location_id=location_id_int,
                    location_flag=str(target_flag),
                )
                if not matched and location_id_int in hangar_fallback_context_ids:
                    matched = asset_chain_has_context(
                        raw_asset,
                        index_by_item_id,
                        location_id=location_id_int,
                        location_flag="Hangar",
                    )
            if not matched:
                continue
            matches_any_location = True
            matched_structure_ids.update(
                context_to_structure_ids.get(location_id_int, set())
            )
            break

        if not matches_any_location:
            continue

        asset = dict(raw_asset)
        asset["source_structure_ids"] = sorted(
            int(sid) for sid in matched_structure_ids
        )
        scoped_assets.append(asset)

    return scoped_assets


def _build_daily_snapshot_inventory(
    *,
    configs: list[MaterialExchangeConfig] | tuple[MaterialExchangeConfig, ...],
) -> dict[str, object]:
    """Return current on-hand inventory stats for configured buy hangars."""

    snapshot: dict[str, object] = {
        "value": Decimal("0"),
        "item_count": 0,
        "type_count": 0,
        "priced_type_count": 0,
        "location_count": 0,
        "hangar_count": 0,
        "assets_scope_missing": False,
    }

    selected_configs: list[MaterialExchangeConfig] = []
    configured_structure_ids: set[int] = set()
    configured_hangar_keys: set[tuple[int, int]] = set()
    corporation_id = 0

    for config in configs or []:
        if not config or not bool(getattr(config, "buy_enabled", True)):
            continue
        try:
            buy_structure_ids = [
                int(sid) for sid in config.get_buy_structure_ids() or []
            ]
        except Exception:
            buy_structure_ids = []
        if not buy_structure_ids:
            continue

        try:
            hangar_division = int(getattr(config, "hangar_division", 0) or 0)
        except (TypeError, ValueError):
            hangar_division = 0
        if hangar_division not in range(1, 8):
            continue

        if corporation_id <= 0:
            try:
                corporation_id = int(getattr(config, "corporation_id", 0) or 0)
            except (TypeError, ValueError):
                corporation_id = 0

        selected_configs.append(config)
        configured_structure_ids.update(buy_structure_ids)
        configured_hangar_keys.update(
            {
                (int(structure_id), int(hangar_division))
                for structure_id in buy_structure_ids
            }
        )

    snapshot["location_count"] = len(configured_structure_ids)
    snapshot["hangar_count"] = len(configured_hangar_keys)

    if not selected_configs or corporation_id <= 0:
        return snapshot

    try:
        corp_assets, assets_scope_missing = get_corp_assets_cached(
            int(corporation_id),
            allow_refresh=False,
        )
    except Exception:
        corp_assets = []
        assets_scope_missing = False

    snapshot["assets_scope_missing"] = bool(assets_scope_missing)
    if not corp_assets:
        return snapshot

    aggregated_quantities: dict[int, int] = {}
    seen_item_ids: set[int] = set()
    for config in selected_configs:
        scoped_assets = _get_snapshot_scoped_corp_assets(
            config=config,
            corp_assets=corp_assets,
        )
        for raw_asset in scoped_assets:
            try:
                item_id = int(raw_asset.get("item_id") or 0)
            except (TypeError, ValueError):
                item_id = 0
            if item_id > 0:
                if item_id in seen_item_ids:
                    continue
                seen_item_ids.add(item_id)

            try:
                type_id = int(raw_asset.get("type_id") or 0)
            except (TypeError, ValueError):
                type_id = 0
            if type_id <= 0:
                continue

            quantity = _normalize_snapshot_asset_quantity(raw_asset)
            if quantity <= 0:
                continue

            aggregated_quantities[type_id] = (
                aggregated_quantities.get(type_id, 0) + quantity
            )

    if not aggregated_quantities:
        return snapshot

    stock_price_rows = (
        MaterialExchangeStock.objects.filter(
            config_id__in=[
                int(config.id) for config in selected_configs if int(config.id or 0) > 0
            ],
            type_id__in=list(aggregated_quantities.keys()),
        )
        .values("type_id")
        .annotate(jita_sell_price=Max("jita_sell_price"))
    )
    price_map = {
        int(row["type_id"]): Decimal(str(row.get("jita_sell_price") or 0))
        for row in stock_price_rows
        if int(row.get("type_id") or 0) > 0
    }

    total_value = Decimal("0")
    priced_type_count = 0
    for type_id, quantity in aggregated_quantities.items():
        jita_sell_price = Decimal(price_map.get(int(type_id)) or 0)
        if jita_sell_price <= 0:
            continue
        total_value += (jita_sell_price * Decimal(str(quantity))).quantize(
            Decimal("0.01")
        )
        priced_type_count += 1

    snapshot.update(
        {
            "value": total_value,
            "item_count": int(sum(aggregated_quantities.values())),
            "type_count": len(aggregated_quantities),
            "priced_type_count": int(priced_type_count),
        }
    )
    return snapshot


def _get_wallet_balance_map(corporation_id: int) -> dict[int, Decimal]:
    """Return wallet balances keyed by division when Corptools data is present."""

    if CorporationWalletDivision is None or int(corporation_id or 0) <= 0:
        return {}

    try:
        rows = CorporationWalletDivision.objects.filter(
            corporation__corporation__corporation_id=int(corporation_id),
        ).values("division", "balance")
    except Exception as exc:
        logger.warning(
            "Failed to read Corptools wallet balances for corp %s: %s",
            corporation_id,
            exc,
        )
        return {}

    balance_map: dict[int, Decimal] = {}
    for row in rows:
        try:
            division = int(row.get("division") or 0)
        except (TypeError, ValueError):
            division = 0
        if division not in range(1, 8):
            continue
        try:
            balance_map[division] = Decimal(str(row.get("balance") or 0)).quantize(
                Decimal("0.01")
            )
        except Exception:
            continue
    return balance_map


def _collect_snapshot_corporation_configs(
    *,
    corporation_id: int | None = None,
) -> dict[int, list[MaterialExchangeConfig]]:
    """Return active buyback configs grouped by corporation."""

    corp_configs: dict[int, list[MaterialExchangeConfig]] = {}
    target_corporation_id = int(corporation_id or 0)
    all_configs_qs = MaterialExchangeConfig.objects.all()
    if target_corporation_id > 0:
        all_configs_qs = all_configs_qs.filter(corporation_id=target_corporation_id)

    all_configs = list(all_configs_qs.order_by("corporation_id", "id"))
    if not all_configs:
        return corp_configs

    try:
        module_enabled = bool(MaterialExchangeSettings.get_solo().is_enabled)
    except Exception:
        module_enabled = True

    active_by_corp: dict[int, list[MaterialExchangeConfig]] = {}
    fallback_by_corp: dict[int, list[MaterialExchangeConfig]] = {}

    for config in all_configs:
        try:
            config_corporation_id = int(config.corporation_id or 0)
        except (TypeError, ValueError):
            config_corporation_id = 0
        if config_corporation_id <= 0:
            continue
        fallback_by_corp.setdefault(config_corporation_id, []).append(config)
        if bool(getattr(config, "is_active", False)):
            active_by_corp.setdefault(config_corporation_id, []).append(config)

    for config_corporation_id, configs in active_by_corp.items():
        corp_configs[config_corporation_id] = configs

    if module_enabled:
        for config_corporation_id, configs in fallback_by_corp.items():
            corp_configs.setdefault(config_corporation_id, configs)

    return corp_configs


def capture_material_exchange_daily_holdings(
    *,
    corporation_id: int | None = None,
    snapshot_date=None,
) -> dict[str, object]:
    """Capture daily wallet + on-hand inventory snapshots and return a report."""

    target_corporation_id = int(corporation_id or 0)
    snapshot_date = snapshot_date or timezone.localdate()
    report: dict[str, object] = {
        "snapshot_date": snapshot_date.isoformat(),
        "saved_rows": 0,
        "corporation_count": 0,
        "warnings": [],
        "errors": [],
        "corporations": [],
    }

    try:
        corp_configs = _collect_snapshot_corporation_configs(
            corporation_id=target_corporation_id or None
        )
    except Exception as exc:
        message = f"Snapshot configuration lookup failed: {exc}"
        logger.exception(message)
        report["errors"].append(message)
        return report

    if not corp_configs:
        if target_corporation_id > 0:
            report["warnings"].append(
                f"Corporation {target_corporation_id}: no active Buyback configs found."
            )
        else:
            report["warnings"].append("No active Buyback configs found.")
        return report

    for corporation_id, configs in corp_configs.items():
        corp_report = {
            "corporation_id": int(corporation_id),
            "config_count": len(configs),
            "saved_rows": 0,
            "warnings": [],
            "errors": [],
        }
        report["corporation_count"] = int(report["corporation_count"]) + 1

        try:
            inventory_snapshot = _build_daily_snapshot_inventory(configs=configs)
        except Exception as exc:
            message = f"Corporation {corporation_id}: inventory snapshot failed: {exc}"
            logger.exception(message)
            corp_report["errors"].append(message)
            report["errors"].append(message)
            report["corporations"].append(corp_report)
            continue

        wallet_balance_map = _get_wallet_balance_map(corporation_id)
        buy_enabled_configs = [
            config for config in configs if bool(getattr(config, "buy_enabled", True))
        ]
        if not buy_enabled_configs:
            corp_report["warnings"].append(
                f"Corporation {corporation_id}: no buy-enabled configs are active for snapshot capture."
            )
        elif int(inventory_snapshot.get("hangar_count") or 0) <= 0:
            corp_report["warnings"].append(
                f"Corporation {corporation_id}: no buy hangars are configured for the active snapshot scope."
            )
        if bool(inventory_snapshot.get("assets_scope_missing")):
            corp_report["warnings"].append(
                f"Corporation {corporation_id}: corp asset scope is missing or stale; snapshot used cached assets."
            )
        if CorporationWalletDivision is None:
            corp_report["warnings"].append(
                f"Corporation {corporation_id}: wallet balances are unavailable because Corptools wallet data is not installed."
            )
        elif not wallet_balance_map:
            corp_report["warnings"].append(
                f"Corporation {corporation_id}: no wallet division balances were available, so total asset values were saved without wallet balances."
            )

        try:
            for wallet_division in range(1, 8):
                wallet_balance = wallet_balance_map.get(int(wallet_division))
                wallet_balance_available = wallet_balance is not None
                total_asset_value = None
                if wallet_balance_available:
                    total_asset_value = (
                        Decimal(str(inventory_snapshot["value"])) + wallet_balance
                    ).quantize(Decimal("0.01"))

                MaterialExchangeDailySnapshot.objects.update_or_create(
                    corporation_id=int(corporation_id),
                    wallet_division=int(wallet_division),
                    snapshot_date=snapshot_date,
                    defaults={
                        "inventory_market_value": inventory_snapshot["value"],
                        "inventory_item_count": int(inventory_snapshot["item_count"]),
                        "inventory_type_count": int(inventory_snapshot["type_count"]),
                        "inventory_priced_type_count": int(
                            inventory_snapshot["priced_type_count"]
                        ),
                        "inventory_location_count": int(
                            inventory_snapshot["location_count"]
                        ),
                        "inventory_hangar_count": int(
                            inventory_snapshot["hangar_count"]
                        ),
                        "wallet_balance": wallet_balance,
                        "wallet_balance_available": bool(wallet_balance_available),
                        "total_asset_value": total_asset_value,
                        "assets_scope_missing": bool(
                            inventory_snapshot["assets_scope_missing"]
                        ),
                    },
                )
                corp_report["saved_rows"] = int(corp_report["saved_rows"]) + 1
                report["saved_rows"] = int(report["saved_rows"]) + 1
        except Exception as exc:
            message = (
                f"Corporation {corporation_id}: failed to save snapshot rows: {exc}"
            )
            logger.exception(message)
            corp_report["errors"].append(message)

        report["warnings"].extend(corp_report["warnings"])
        report["errors"].extend(corp_report["errors"])
        report["corporations"].append(corp_report)

    return report


@shared_task(
    autoretry_for=(Exception,),
    retry_kwargs={"max_retries": 3, "countdown": 15},
    rate_limit="20/m",
    time_limit=300,
    soft_time_limit=280,
)
def snapshot_material_exchange_daily_holdings(
    corporation_id: int | None = None,
) -> dict[str, object]:
    """Save daily wallet + on-hand inventory snapshots for Buyback history."""

    report = capture_material_exchange_daily_holdings(corporation_id=corporation_id)
    saved_rows = int(report.get("saved_rows") or 0)
    corporation_count = int(report.get("corporation_count") or 0)
    warnings = list(report.get("warnings") or [])
    errors = list(report.get("errors") or [])

    logger.info(
        "Saved %s Buyback daily snapshot row(s) for %s corporation(s)",
        saved_rows,
        corporation_count,
    )
    if warnings:
        logger.warning(
            "Buyback daily snapshot warnings: %s",
            " | ".join(str(item) for item in warnings[:10]),
        )
    if errors:
        logger.error(
            "Buyback daily snapshot errors: %s",
            " | ".join(str(item) for item in errors[:10]),
        )
    emit_analytics_event(
        task="material_exchange.snapshot_daily_holdings",
        label="success" if not errors else "warning",
        result="success" if not errors else "warning",
        value=max(saved_rows, 1),
    )
    return report


@shared_task(
    autoretry_for=(Exception,),
    retry_kwargs={"max_retries": 3, "countdown": 5},
    rate_limit="100/m",
    time_limit=300,
    soft_time_limit=280,
)
def sync_material_exchange_stock():
    """
    Celery task to sync material stock from ESI corp assets.
    Delegates to the implementation function.
    """
    _sync_stock_impl()


def _sync_stock_impl():
    """
    Implementation of material stock synchronization.
    Can be called from Celery tasks or directly from other async tasks.
    """
    try:
        config = MaterialExchangeConfig.objects.first()
        if not config:
            logger.warning("Buyback not configured - skipping stock sync")
            return

        # Filter assets for specific structure and hangar division
        # hangar_division maps to flag: CorpSAG1 = division 1, etc.
        hangar_flag_map = {
            1: "CorpSAG1",
            2: "CorpSAG2",
            3: "CorpSAG3",
            4: "CorpSAG4",
            5: "CorpSAG5",
            6: "CorpSAG6",
            7: "CorpSAG7",
        }
        target_flag = hangar_flag_map.get(config.hangar_division)
        if not target_flag:
            logger.warning(
                "Invalid hangar division %s on config %s; cannot filter assets",
                config.hangar_division,
                config.pk,
            )
            return

        stock_updates: dict[int, int] = {}
        stock_source_structures: dict[int, set[int]] = {}

        corp_assets_result = get_corp_assets_cached(int(config.corporation_id))
        if isinstance(corp_assets_result, tuple):
            corp_assets = corp_assets_result[0]
            assets_scope_missing = (
                corp_assets_result[1] if len(corp_assets_result) > 1 else False
            )
        else:
            corp_assets = corp_assets_result or []
            assets_scope_missing = False
        if assets_scope_missing:
            logger.warning("Missing corp assets scope for %s", config.corporation_id)

        target_structure_ids = config.get_buy_structure_ids()
        if not target_structure_ids:
            logger.warning(
                "No buy locations configured on Buyback config %s; clearing stock",
                config.pk,
            )
            MaterialExchangeStock.objects.filter(config=config).delete()
            return

        # Upwell structures store corp hangar contents under the OfficeFolder item_id.
        # Stations (and some locations) use the structure/station id directly.
        effective_location_ids: list[int] = []
        context_to_structure_ids: dict[int, set[int]] = {}
        hangar_fallback_context_ids: set[int] = set()
        for structure_id in target_structure_ids:
            structure_id_int = int(structure_id)
            office_folder_item_id = get_office_folder_item_id_from_assets(
                corp_assets,
                structure_id=structure_id_int,
            )
            candidate_context_ids: list[int] = [structure_id_int]
            if office_folder_item_id is not None:
                office_folder_item_id_int = int(office_folder_item_id)
                candidate_context_ids.append(office_folder_item_id_int)
                candidate_context_ids.append(
                    make_managed_hangar_location_id(
                        office_folder_item_id_int,
                        int(config.hangar_division),
                    )
                )
            else:
                # Some station/direct corp-asset payloads expose hangar context as
                # location_flag="Hangar" at the structure location (no OfficeFolder row).
                # Allow a Hangar fallback for those contexts so container-held items
                # are still included in stock sync.
                hangar_fallback_context_ids.add(structure_id_int)

            for context_id in candidate_context_ids:
                context_id_int = int(context_id)
                if context_id_int not in effective_location_ids:
                    effective_location_ids.append(context_id_int)
                structure_ids = context_to_structure_ids.setdefault(
                    context_id_int, set()
                )
                structure_ids.add(structure_id_int)

        index_by_item_id = build_asset_index_by_item_id(corp_assets or [])
        matched_assets_by_structure: dict[int, int] = {}

        def _asset_chain_contains_location(asset_row: dict, location_id: int) -> bool:
            current = asset_row
            seen: set[int] = set()
            target_id = int(location_id)
            for _ in range(25):
                try:
                    current_location_id = int(current.get("location_id", 0) or 0)
                except (TypeError, ValueError):
                    return False
                if current_location_id == target_id:
                    return True
                parent = index_by_item_id.get(current_location_id)
                if not parent:
                    return False
                if current_location_id in seen:
                    return False
                seen.add(current_location_id)
                current = parent
            return False

        for asset in corp_assets:
            # Assets can be inside containers (cans/boxes) which have their own item_id.
            # In those cases the child asset location_id points to the container item_id,
            # and the container carries the actual hangar context.
            matches_any_location = False
            matched_structure_ids: set[int] = set()
            for location_id in effective_location_ids:
                location_id_int = int(location_id)
                if location_id_int < 0:
                    # Managed hangar location ids already encode the division.
                    # Match by location chain only to support payloads where
                    # location_flag is "Hangar" instead of "CorpSAGx".
                    matched = _asset_chain_contains_location(asset, location_id_int)
                else:
                    matched = asset_chain_has_context(
                        asset,
                        index_by_item_id,
                        location_id=location_id_int,
                        location_flag=str(target_flag),
                    )
                    if not matched and location_id_int in hangar_fallback_context_ids:
                        matched = asset_chain_has_context(
                            asset,
                            index_by_item_id,
                            location_id=location_id_int,
                            location_flag="Hangar",
                        )
                if matched:
                    matches_any_location = True
                    structure_candidates = context_to_structure_ids.get(
                        location_id_int, set()
                    )
                    matched_structure_ids = {int(sid) for sid in structure_candidates}
                    break
            if not matches_any_location:
                continue

            try:
                type_id = int(asset.get("type_id"))
            except (TypeError, ValueError):
                continue

            qty_raw = asset.get("quantity", 1)
            try:
                quantity = int(qty_raw or 0)
            except (TypeError, ValueError):
                quantity = 1
            if quantity <= 0:
                quantity = 1 if asset.get("is_singleton") else 0

            stock_updates[type_id] = stock_updates.get(type_id, 0) + quantity
            if matched_structure_ids:
                type_structures = stock_source_structures.setdefault(type_id, set())
                type_structures.update(matched_structure_ids)
                for matched_structure_id in matched_structure_ids:
                    matched_assets_by_structure[matched_structure_id] = (
                        matched_assets_by_structure.get(matched_structure_id, 0)
                        + quantity
                    )

        logger.info(
            "Loaded %d asset types from cache for %d buy location(s), division %s",
            len(stock_updates),
            len(target_structure_ids),
            config.hangar_division,
        )
        if matched_assets_by_structure:
            logger.info(
                "Buy stock matched quantities by structure: %s",
                ", ".join(
                    f"{sid}={qty}"
                    for sid, qty in sorted(matched_assets_by_structure.items())
                ),
            )

        source_structure_name_map = config.get_buy_structure_name_map()
        source_structure_ids_to_resolve = sorted(
            {
                int(structure_id)
                for structure_ids in stock_source_structures.values()
                for structure_id in structure_ids
                if int(structure_id) not in source_structure_name_map
            }
        )
        if source_structure_ids_to_resolve:
            try:
                resolved_structure_names = resolve_structure_names(
                    source_structure_ids_to_resolve,
                    corporation_id=int(config.corporation_id),
                    schedule_async=True,
                )
                for structure_id, structure_name in resolved_structure_names.items():
                    structure_id_int = int(structure_id)
                    structure_name_clean = (str(structure_name or "")).strip()
                    if structure_name_clean:
                        source_structure_name_map[structure_id_int] = (
                            structure_name_clean
                        )
            except Exception as exc:
                logger.debug(
                    "Failed to resolve stock source structure names for config %s: %s",
                    config.pk,
                    exc,
                )

        # Update MaterialExchangeStock with atomic transaction
        with transaction.atomic():
            # Desired set of type_ids based on current corp assets
            desired_ids = {int(tid) for tid in stock_updates.keys()}
            now = timezone.now()

            # Current set of type_ids in MaterialExchangeStock for this config
            existing_stocks = MaterialExchangeStock.objects.filter(
                config=config
            ).values_list("type_id", "quantity")
            current_data = {int(tid): int(qty) for tid, qty in existing_stocks}
            current_ids = set(current_data.keys())

            # Delete items that are no longer present
            to_delete = current_ids - desired_ids
            if to_delete:
                deleted_count, _ = MaterialExchangeStock.objects.filter(
                    config=config, type_id__in=list(to_delete)
                ).delete()
                logger.info(
                    "Deleted %d obsolete stock items for config %s",
                    deleted_count,
                    config.pk,
                )

            # If no assets found, ensure table reflects reality (empty)
            if not desired_ids and current_ids:
                deleted_count, _ = MaterialExchangeStock.objects.filter(
                    config=config
                ).delete()
                logger.info(
                    "Cleared all stock items for config %s (no assets in structure)",
                    config.pk,
                )

            # Separate new vs existing items for bulk operations
            to_create = []
            to_update = []

            # Fetch existing items with their PKs for updates
            existing_items = {
                int(item.type_id): item
                for item in MaterialExchangeStock.objects.filter(config=config)
            }

            # Track which items had quantity changes
            items_with_qty_change = set()

            for type_id, quantity in stock_updates.items():
                type_id = int(type_id)
                quantity = int(quantity or 0)
                type_name = get_type_name(type_id)

                if type_id not in current_ids:
                    # New item
                    source_structure_ids = sorted(
                        int(sid) for sid in stock_source_structures.get(type_id, set())
                    )
                    source_structure_names = [
                        source_structure_name_map.get(int(sid))
                        or f"Structure {int(sid)}"
                        for sid in source_structure_ids
                    ]
                    to_create.append(
                        MaterialExchangeStock(
                            config=config,
                            type_id=type_id,
                            type_name=type_name,
                            quantity=quantity,
                            source_structure_ids=source_structure_ids,
                            source_structure_names=source_structure_names,
                            last_stock_sync=now,
                        )
                    )
                else:
                    existing_item = existing_items[type_id]
                    source_structure_ids = sorted(
                        int(sid) for sid in stock_source_structures.get(type_id, set())
                    )
                    source_structure_names = [
                        source_structure_name_map.get(int(sid))
                        or f"Structure {int(sid)}"
                        for sid in source_structure_ids
                    ]
                    # Check if quantity or type_name changed
                    if quantity != current_data[type_id]:
                        existing_item.quantity = quantity
                        items_with_qty_change.add(type_id)
                    # Always update type_name in case it changed
                    if existing_item.type_name != type_name:
                        existing_item.type_name = type_name
                    existing_item.source_structure_ids = source_structure_ids
                    existing_item.source_structure_names = source_structure_names
                    # Always update last_stock_sync and updated_at for all existing items
                    existing_item.last_stock_sync = now
                    existing_item.updated_at = now
                    to_update.append(existing_item)

            # Bulk create new items
            if to_create:
                MaterialExchangeStock.objects.bulk_create(
                    to_create,
                    batch_size=500,
                    ignore_conflicts=False,
                )
                logger.info(
                    "Created %d new stock items for config %s",
                    len(to_create),
                    config.pk,
                )

            # Bulk update existing items (all items get last_stock_sync and updated_at updated)
            if to_update:
                MaterialExchangeStock.objects.bulk_update(
                    to_update,
                    fields=[
                        "quantity",
                        "type_name",
                        "source_structure_ids",
                        "source_structure_names",
                        "last_stock_sync",
                        "updated_at",
                    ],
                    batch_size=500,
                )
                logger.info(
                    "Updated %d stock items for config %s (qty changes: %d)",
                    len(to_update),
                    config.pk,
                    len(items_with_qty_change),
                )

            logger.debug(
                "Stock sync summary: created=%d, updated=%d, deleted=%d",
                len(to_create),
                len(to_update),
                len(to_delete),
            )

            config.last_stock_sync = now
            config.save(update_fields=["last_stock_sync"])

        logger.info(
            "Buyback stock sync completed: %s types updated",
            len(stock_updates),
        )

        cache.set(
            me_stock_sync_cache_version_key(int(config.corporation_id)),
            int(ME_STOCK_SYNC_CACHE_VERSION),
            _ME_CACHE_VERSION_TTL_SECONDS,
        )

        # Auto-sync prices after stock updates so buy page has prices
        buy_browse_snapshot_refreshed = False
        try:
            sync_material_exchange_prices()
            buy_browse_snapshot_refreshed = True
        except Exception as exc:  # pragma: no cover - defensive
            logger.warning("Auto price sync failed after stock sync: %s", exc)
        if not buy_browse_snapshot_refreshed or not stock_updates:
            _refresh_buy_browse_snapshot_cache_for_config(config)

        emit_analytics_event(
            task="material_exchange.sync_stock",
            label="success",
            result="success",
            value=max(len(stock_updates), 1),
        )

    except Exception as e:
        logger.exception(f"Error syncing buyback stock: {e}")
        emit_analytics_event(
            task="material_exchange.sync_stock",
            label="failed",
            result="error",
        )


@shared_task(
    autoretry_for=(Exception,),
    retry_kwargs={"max_retries": 3, "countdown": 10},
    rate_limit="100/m",
    time_limit=60,
    soft_time_limit=50,
)
def sync_material_exchange_prices():
    """
    Sync Jita buy/sell prices from Fuzzwork API for all stock items.
    Updates MaterialExchangeStock jita_buy_price and jita_sell_price.
    """
    try:
        stock_items = MaterialExchangeStock.objects.filter(quantity__gt=0)
        if not stock_items.exists():
            logger.info("No stock items to sync prices for")
            return

        # Collect all type_ids
        type_ids = list(stock_items.values_list("type_id", flat=True))
        config_ids = sorted(
            {
                int(config_id)
                for config_id in stock_items.values_list("config_id", flat=True)
                if int(config_id) > 0
            }
        )

        # Local
        from ..services.fuzzwork import FuzzworkError, fetch_fuzzwork_prices

        try:
            prices = fetch_fuzzwork_prices(type_ids, timeout=30)
        except FuzzworkError as exc:
            logger.error("Failed to fetch prices from Fuzzwork: %s", exc)
            return

        refreshed_config_ids: list[int] = []
        price_sync_completed_at = timezone.now()

        # Update stock prices
        with transaction.atomic():
            for stock_item in stock_items:
                price_info = prices.get(int(stock_item.type_id))
                if price_info:
                    # Fuzzwork returns buy/sell prices
                    jita_buy = price_info.get("buy", Decimal("0"))
                    jita_sell = price_info.get("sell", Decimal("0"))

                    stock_item.jita_buy_price = jita_buy
                    stock_item.jita_sell_price = jita_sell
                    stock_item.save(update_fields=["jita_buy_price", "jita_sell_price"])

                    logger.debug(
                        f"Price sync: {get_type_name(stock_item.type_id)} "
                        f"buy={jita_buy:,.2f} sell={jita_sell:,.2f}"
                    )

            if config_ids:
                configs_to_update = list(
                    MaterialExchangeConfig.objects.filter(id__in=config_ids)
                )
                for config in configs_to_update:
                    config.last_price_sync = price_sync_completed_at
                if configs_to_update:
                    MaterialExchangeConfig.objects.bulk_update(
                        configs_to_update,
                        fields=["last_price_sync"],
                        batch_size=200,
                    )
                    refreshed_config_ids = [
                        int(config.id) for config in configs_to_update
                    ]

        logger.info(f"Buyback prices sync completed: {len(type_ids)} types updated")
        _refresh_buy_browse_snapshot_cache_for_config_ids(refreshed_config_ids)
        emit_analytics_event(
            task="material_exchange.sync_prices",
            label="success",
            result="success",
            value=max(len(type_ids), 1),
        )

    except Exception as e:
        logger.exception(f"Error syncing buyback prices: {e}")
        emit_analytics_event(
            task="material_exchange.sync_prices",
            label="failed",
            result="error",
        )
