# Standard Library
from decimal import Decimal

# Django
from django.core.cache import cache

# Alliance Auth
from allianceauth.eveonline.models import EveCharacter

# AA Example App
from indy_hub.services.esi_client import ESIRateLimitError, shared_client
from indy_hub.services.public_contracts import (
    PublicContractsError,
    _coerce_openapi_value,
    _normalize_openapi_rows,
    _resolve_operation,
    _run_openapi_operation,
)
from indy_hub.services.sde_lookup import get_station_system_id, get_type_info

SYSTEMS = {
    "F9-FUV": (30002320, 10000027),
    "LXQ2-T": (30002355, 10000027),
    "9WVY-F": (30005137, 10000066),
}
# Authoritative structure IDs supplied by the operator. Public-contract
# locations can be structure IDs, and matching them directly avoids depending
# on structure/station resolution before deciding whether a contract belongs
# to one of the target locations.
TARGET_LOCATIONS = {
    1036732971380: "F9-FUV",
    1051373249547: "LXQ2-T",
    1051373639126: "9WVY-F",
}
CAPITAL_GROUP_IDS = {30, 485, 513, 547, 659, 883}
MIN_CONTRACT_PRICE = Decimal("500000000")
SCAN_STATE_TIMEOUT = 7 * 24 * 60 * 60
STRUCTURE_SYSTEM_CACHE_TTL = 7 * 24 * 60 * 60
STRUCTURE_DENIED_CACHE_TTL = 24 * 60 * 60
# Minimum number of non-hull item rows per hull for a contract to count as
# fitted. Fitted modules show up as one row each.
ITEMS_PER_HULL = 5


def _fit_label(hull_count: int, item_count: int) -> str:
    if item_count <= 0:
        return "Unfit"
    if item_count >= max(1, hull_count) * ITEMS_PER_HULL:
        return "Likely Fit"
    return "Likely Partially Fit"


def _format_ship_count(name: str, count: int) -> str:
    return f"{name} (x{count})" if count > 1 else name


def _primary_ship(ship_counts: dict, capital_ships: list) -> str:
    if capital_ships:
        return capital_ships[0]
    # max() keeps the first-seen entry on ties (dicts preserve insertion order).
    return max(ship_counts, key=lambda name: ship_counts[name])


def _ship_label(ship_counts: dict, primary: str) -> str:
    if len(ship_counts) == 1:
        return _format_ship_count(primary, ship_counts[primary])
    total = sum(ship_counts.values())
    others = total - ship_counts[primary]
    return f"{primary} +{others} more ({total} hulls)"


def _ship_contents(ship_counts: dict, primary: str) -> list:
    if len(ship_counts) <= 1:
        return []
    ordered = [primary] + [name for name in ship_counts if name != primary]
    return [_format_ship_count(name, ship_counts[name]) for name in ordered]


def _format_isk(value: Decimal) -> str:
    if value >= Decimal("1000000000"):
        number = value / Decimal("1000000000")
        suffix = "bil"
    else:
        number = value / Decimal("1000000")
        suffix = "mil"
    formatted = f"{number:.2f}".rstrip("0").rstrip(".")
    return f"{formatted}{suffix}"


def _value(row, *keys):
    for key in keys:
        if key in row:
            return row[key]
        camel = key.split("_")[0] + "".join(part.title() for part in key.split("_")[1:])
        if camel in row:
            return row[camel]
    return None


def scan_public_contracts(
    character_id: int = 0, max_pages: int = 2000, progress_callback=None
):
    result_rows = []
    state_key = f"indy-hub:public-contract-scan-results:{int(character_id or 0)}"
    previous_rows = cache.get(state_key) or []
    previous_by_id = {
        int(row["contract_id"]): row for row in previous_rows if row.get("contract_id")
    }
    diagnostics = {
        "target_matches": 0,
        "total_contracts": 0,
        "structure_failures": 0,
        "unresolved_locations": 0,
        "item_rows": 0,
        "ship_hulls": 0,
    }

    def log(msg):
        if progress_callback:
            try:
                progress_callback(msg, diagnostics)
            except TypeError:
                progress_callback(msg)

    esi_token = None
    if character_id:
        try:
            esi_token = shared_client._get_token(
                character_id, "esi-universe.read_structures.v1"
            )
            char = EveCharacter.objects.get(character_id=character_id)
            log(f"Character: {char.character_name}")
        except Exception:
            esi_token = None
            log(f"Character ID: {character_id} (Token failed)")
    else:
        log("Character: Public (No token)")

    contracts_op = _resolve_operation("Contracts", "get_contracts_public_region_id")
    items_op = _resolve_operation("Contracts", "get_contracts_public_items_contract_id")
    structure_op = _resolve_operation(
        "Universe", "get_universe_structures_structure_id"
    )

    if not all((contracts_op, items_op)):
        raise RuntimeError(
            "AA ESI client is missing a required public-contract operation."
        )

    type_cache, location_cache, seen = {}, {}, set()

    def call(operation, **kwargs):
        return _coerce_openapi_value(_run_openapi_operation(operation, **kwargs))

    def structure_system(structure_id):
        # The route needs a token. Structures the character cannot dock at return
        # 403, which counts against the ESI error limit, so remember those too.
        if not esi_token or not structure_op:
            return 0
        cache_key = f"indy-hub:structure-system:{int(character_id)}:{int(structure_id)}"
        cached = cache.get(cache_key)
        if cached is not None:
            return cached
        try:
            rows = call(structure_op, structure_id=structure_id, token=esi_token)
        except PublicContractsError as exc:
            if exc.status_code != 403:
                return 0
            rows = None
        row = rows[0] if isinstance(rows, list) and rows else rows
        system_id = int(_value(row or {}, "solar_system_id") or 0)
        cache.set(
            cache_key,
            system_id,
            STRUCTURE_SYSTEM_CACHE_TTL if system_id else STRUCTURE_DENIED_CACHE_TTL,
        )
        return system_id

    def location_system(location_id):
        if location_id in location_cache:
            return location_cache[location_id]
        if location_id in TARGET_LOCATIONS:
            system_id = SYSTEMS[TARGET_LOCATIONS[location_id]][0]
        elif location_id >= 1_000_000_000:
            system_id = structure_system(location_id)
            if not system_id:
                diagnostics["structure_failures"] += 1
        else:
            system_id = get_station_system_id(location_id) or 0
        location_cache[location_id] = system_id
        if not system_id:
            diagnostics["unresolved_locations"] += 1
        return system_id

    region_targets = {}
    for system_name, (system_id, region_id) in SYSTEMS.items():
        if region_id not in region_targets:
            region_targets[region_id] = {}
        region_targets[region_id][system_id] = system_name

    log(
        f"Scanning public contracts with AA's {'authenticated' if esi_token else 'public'} ESI client..."
    )

    for region_id, target_systems in region_targets.items():
        log(f"Scanning region {region_id} for {', '.join(target_systems.values())}...")
        # django-esi follows X-Pages itself: one call returns the whole region.
        try:
            rows = _normalize_openapi_rows(call(contracts_op, region_id=region_id))
        except ESIRateLimitError:
            raise
        except Exception as exc:
            log(f"  ESI request failed: {type(exc).__name__}: {exc}")
            continue
        log(f"  {len(rows)} contracts")

        contract_items = {}
        all_type_ids = set()
        for contract in rows:
            cid = int(_value(contract, "contract_id") or 0)
            ctype = _value(contract, "type")
            status = str(_value(contract, "status") or "").lower()
            if status in {"completed", "deleted"}:
                # Terminal contracts are not current listings.
                continue
            # The public-contract endpoint commonly omits status. In
            # that response shape, the endpoint itself represents the
            # outstanding listing. Reject only explicit terminal states.
            if status and status != "outstanding":
                continue
            if cid in seen or ctype not in ("item_exchange", "auction"):
                continue

            locs = [
                int(_value(contract, "start_location_id") or 0),
                int(_value(contract, "end_location_id") or 0),
            ]
            res_sys_ids = {location_system(x) for x in locs if x}
            is_target = any(
                location_id in TARGET_LOCATIONS for location_id in locs
            ) or any(sid in target_systems for sid in res_sys_ids)
            is_potential = is_target or any(sid == 0 for sid in res_sys_ids)

            if not is_potential:
                continue

            try:
                items_payload = call(items_op, contract_id=cid)
                contract_items[cid] = _normalize_openapi_rows(items_payload)
                for item in contract_items[cid]:
                    all_type_ids.add(int(_value(item, "type_id") or 0))
            except ESIRateLimitError:
                raise
            except Exception:
                continue

        type_cache.update(get_type_info(all_type_ids - type_cache.keys()))

        for contract in rows:
            cid = int(_value(contract, "contract_id") or 0)
            ctype = _value(contract, "type")
            status = str(_value(contract, "status") or "").lower()
            if status and status != "outstanding":
                continue
            if cid in seen or ctype not in ("item_exchange", "auction"):
                continue
            if cid not in contract_items:
                continue

            seen.add(cid)
            diagnostics["total_contracts"] += 1

            locations = [
                int(_value(contract, "start_location_id") or 0),
                int(_value(contract, "end_location_id") or 0),
            ]
            resolved_system_ids = {location_system(x) for x in locations if x}
            # A zero system ID means the location could not be resolved.
            # Do not present those contracts as matches for the target
            # systems; they were only fetched so diagnostics can account
            # for them when a structure token is unavailable.
            direct_target_name = next(
                (
                    TARGET_LOCATIONS[location_id]
                    for location_id in locations
                    if location_id in TARGET_LOCATIONS
                ),
                None,
            )
            if not direct_target_name and not any(
                sid in target_systems for sid in resolved_system_ids
            ):
                continue
            matching_system_name = None
            label_system = None
            if direct_target_name:
                matching_system_name = direct_target_name
                diagnostics["target_matches"] += 1
                label_system = direct_target_name
            for loc_sys_id in resolved_system_ids:
                if matching_system_name:
                    break
                if loc_sys_id in target_systems:
                    matching_system_name = target_systems[loc_sys_id]
                    diagnostics["target_matches"] += 1
                    label_system = matching_system_name
                    break
                if loc_sys_id > 0:
                    label_system = f"System {loc_sys_id}"

            if not label_system:
                label_system = (
                    f"Location {locations[0]}"
                    if locations and locations[0]
                    else "Unknown"
                )

            ship_counts = {}
            capital_ships = []
            non_ship_item_count = 0
            for item in contract_items[cid]:
                diagnostics["item_rows"] += 1
                # ESI marks bundle components with is_included=false.
                # Older/mocked responses may omit the field; treat those
                # rows as included rather than silently dropping them.
                if _value(item, "is_included") is False:
                    continue
                type_id = int(_value(item, "type_id") or 0)
                if type_id not in type_cache:
                    continue
                info = type_cache[type_id]
                name = str(_value(info, "name") or type_id)
                group_id = int(_value(info, "group_id") or 0)
                if _value(info, "category_id") == 6 or group_id in CAPITAL_GROUP_IDS:
                    try:
                        quantity = max(1, int(_value(item, "quantity") or 1))
                    except (TypeError, ValueError):
                        quantity = 1
                    ship_counts[name] = ship_counts.get(name, 0) + quantity
                    if group_id in CAPITAL_GROUP_IDS:
                        capital_ships.append(name)
                    diagnostics["ship_hulls"] += quantity
                else:
                    non_ship_item_count += 1
            if ship_counts:
                contract_price = Decimal(str(_value(contract, "price") or 0)) + Decimal(
                    str(_value(contract, "reward") or 0)
                )
                if contract_price < MIN_CONTRACT_PRICE:
                    continue
                total_hulls = sum(ship_counts.values())
                primary_ship = _primary_ship(ship_counts, capital_ships)
                ship_label = _ship_label(ship_counts, primary_ship)
                nested_ships = _ship_contents(ship_counts, primary_ship)
                fit_label = _fit_label(total_hulls, non_ship_item_count)
                result_rows.append(
                    {
                        "contract_id": cid,
                        "location": label_system,
                        "location_order": {
                            "F9-FUV": 0,
                            "LXQ2-T": 1,
                            "9WVY-F": 2,
                        }.get(label_system, 99),
                        "price": contract_price,
                        "text": f"{ship_label} - {_format_isk(contract_price)} - {label_system} - {fit_label}",
                        "contents": nested_ships,
                        "hull_count": total_hulls,
                        "is_new": cid not in previous_by_id,
                    }
                )
                res_str = result_rows[-1]["text"]
                log(f"FOUND: {res_str}")

    for row in result_rows:
        row["is_new"] = row["contract_id"] not in previous_by_id

    result_rows.sort(key=lambda row: (row["location_order"], -row["price"]))
    results = []
    previous_location = None
    for row in result_rows:
        if row["location"] != previous_location:
            results.append(f"### Contracts Available in {row['location']}")
            previous_location = row["location"]
        prefix = "**NEW** " if row.get("is_new") else ""
        results.append(f"- {prefix}{row['text']}")
        if row["contents"]:
            contents = ", ".join(row["contents"])
            results.append(f"   - {contents}")

    cache.set(state_key, result_rows, timeout=SCAN_STATE_TIMEOUT)

    return {
        "results": results,
        "diagnostics": diagnostics,
        "esi_token_used": bool(esi_token),
    }
