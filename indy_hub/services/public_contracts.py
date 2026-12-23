"""Helpers for querying public ESI contract data for blueprint copies."""

from __future__ import annotations

# Standard Library
from datetime import datetime, timezone
from decimal import Decimal

# Alliance Auth
from allianceauth.services.hooks import get_extension_logger
from esi.exceptions import (
    ESIBucketLimitException,
    ESIErrorLimitException,
    HTTPError,
)

# AA Example App
# Local
from indy_hub.services.cache_utils import get_or_set_cache_with_lock
from indy_hub.services.esi_client import (
    ESIRateLimitError,
    run_operation,
    shared_client,
    token_rate_limit_wait_seconds,
)
from indy_hub.services.sde_lookup import get_station_system_id

logger = get_extension_logger(__name__)

THE_FORGE_REGION_ID = 10000002
JITA_STATION_ID = 60003760
JITA_SYSTEM_ID = 30000142
PUBLIC_CONTRACTS_ROUTE_CACHE_TTL_SECONDS = 1800
PUBLIC_CONTRACT_ITEMS_ROUTE_CACHE_TTL_SECONDS = 3600
PUBLIC_BPC_OFFERS_CACHE_TTL_SECONDS = 3600


class PublicContractsError(Exception):
    """Raised when public contract fetching fails."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


def _parse_esi_datetime(value: object) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _format_openapi_exception_details(exc: Exception) -> str:
    parts: list[str] = []
    status_code = getattr(exc, "status_code", None)
    if status_code is not None:
        parts.append(f"status={status_code}")

    response = getattr(exc, "response", None)
    if response is not None:
        resp_status = getattr(response, "status_code", None)
        if resp_status is not None:
            parts.append(f"response_status={resp_status}")
        headers = getattr(response, "headers", None)
        if headers:
            try:
                content_type = headers.get("content-type")
            except Exception:
                content_type = None
            if content_type:
                parts.append(f"content_type={content_type}")
        body_text = None
        try:
            body_text = getattr(response, "text", None)
        except Exception:
            body_text = None
        if body_text:
            body_snippet = str(body_text).strip().replace("\n", " ")[:220]
            if body_snippet:
                parts.append(f"body='{body_snippet}'")

    return " | ".join(parts)


def _resolve_operation(resource: str, snake_name: str):
    client = shared_client.client
    resource_obj = getattr(client, resource, None)
    if resource_obj is None:
        return None

    operation = getattr(resource_obj, snake_name, None)
    if callable(operation):
        return operation

    camel_name = "".join(part.capitalize() for part in snake_name.split("_"))
    operation = getattr(resource_obj, camel_name, None)
    return operation if callable(operation) else None


def _coerce_openapi_value(value, *, _depth: int = 0):
    if _depth > 8:
        return None
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, dict):
        return {
            str(key): _coerce_openapi_value(item, _depth=_depth + 1)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple, set)):
        return [_coerce_openapi_value(item, _depth=_depth + 1) for item in value]

    for attr in ("model_dump", "dict", "to_dict"):
        converter = getattr(value, attr, None)
        if callable(converter):
            try:
                converted = converter()
            except Exception:
                converted = None
            if converted is not None:
                return _coerce_openapi_value(converted, _depth=_depth + 1)

    object_dict = getattr(value, "__dict__", None)
    if isinstance(object_dict, dict) and object_dict:
        return {
            str(key): _coerce_openapi_value(item, _depth=_depth + 1)
            for key, item in object_dict.items()
            if not str(key).startswith("_")
        }

    return str(value)


def _normalize_openapi_rows(payload) -> list[dict]:
    base_payload = payload
    if isinstance(payload, tuple) and len(payload) > 0:
        base_payload = payload[0]

    coerced = _coerce_openapi_value(base_payload)
    if not isinstance(coerced, list):
        return []

    rows: list[dict] = []
    for item in coerced:
        if isinstance(item, dict):
            rows.append(item)
    return rows


def _is_openapi_rows_payload(payload) -> bool:
    if isinstance(payload, list):
        return True
    if isinstance(payload, tuple) and len(payload) > 0 and isinstance(payload[0], list):
        return True
    return False


def _run_openapi_operation(operation, **kwargs):
    """Run a public ESI operation; returns None on 404.

    Rate and error limits are raised as ESIRateLimitError so callers stop instead
    of spending what is left of the error budget.
    """
    name = getattr(operation, "__name__", repr(operation))
    try:
        return run_operation(lambda: operation(**kwargs))
    except (ESIErrorLimitException, ESIBucketLimitException) as exc:
        raise ESIRateLimitError(retry_after=getattr(exc, "reset", None)) from exc
    except HTTPError as exc:
        status_code = getattr(exc, "status_code", None)
        if status_code == 404:
            return None
        if status_code == 429:
            retry_after, remaining = token_rate_limit_wait_seconds(exc, 60)
            raise ESIRateLimitError(
                retry_after=retry_after, remaining=remaining
            ) from exc
        details = _format_openapi_exception_details(exc)
        logger.debug("OpenAPI call failed for %s: %s", name, details)
        raise PublicContractsError(
            f"{type(exc).__name__}: {exc}", status_code=status_code
        ) from exc
    except Exception as exc:
        raise PublicContractsError(f"{type(exc).__name__}: {exc}") from exc


def _fetch_public_contracts_cached(*, get_public_contracts) -> list[dict]:
    """Return every public contract in The Forge.

    django-esi follows ``X-Pages`` itself, so one call covers all pages.
    """

    def _loader() -> list[dict]:
        return _normalize_openapi_rows(
            _run_openapi_operation(get_public_contracts, region_id=THE_FORGE_REGION_ID)
        )

    rows = get_or_set_cache_with_lock(
        cache_key=f"indy_hub:esi:contracts:public:{THE_FORGE_REGION_ID}:v6",
        ttl_seconds=PUBLIC_CONTRACTS_ROUTE_CACHE_TTL_SECONDS,
        loader=_loader,
        lock_ttl_seconds=120,
        wait_timeout_seconds=10.0,
        poll_interval_seconds=0.2,
    )
    return rows if isinstance(rows, list) else []


def _fetch_public_contract_items_cached(
    *,
    get_public_contract_items,
    contract_id: int,
) -> list[dict]:
    def _loader() -> list[dict]:
        try:
            payload = _run_openapi_operation(
                get_public_contract_items, contract_id=int(contract_id)
            )
        except PublicContractsError as exc:
            # Never let a single bad contract poison all lookups.
            logger.debug(
                "Skipping public contract items contract_id=%s due to fetch/decoding error: %s",
                contract_id,
                exc,
            )
            return []
        return _normalize_openapi_rows(payload)

    rows = get_or_set_cache_with_lock(
        cache_key=f"indy_hub:esi:contracts:public_items:{int(contract_id)}:v6",
        ttl_seconds=PUBLIC_CONTRACT_ITEMS_ROUTE_CACHE_TTL_SECONDS,
        loader=_loader,
        lock_ttl_seconds=20,
        wait_timeout_seconds=8.0,
        poll_interval_seconds=0.2,
    )
    return rows if isinstance(rows, list) else []


def _snake_to_camel(name: str) -> str:
    parts = str(name or "").split("_")
    if not parts:
        return str(name or "")
    return parts[0] + "".join(part.capitalize() for part in parts[1:])


def _row_value(row: dict, *keys: str):
    if not isinstance(row, dict):
        return None
    for key in keys:
        if key in row:
            return row.get(key)
        camel_key = _snake_to_camel(key)
        if camel_key in row:
            return row.get(camel_key)
    return None


def _is_jita_contract(contract: dict) -> bool:
    start_location_id = int(_row_value(contract, "start_location_id") or 0)
    end_location_id = int(_row_value(contract, "end_location_id") or 0)
    return _is_jita_location_id(start_location_id) or _is_jita_location_id(
        end_location_id
    )


def _is_jita_location_id(location_id: int) -> bool:
    try:
        location_id = int(location_id or 0)
    except (TypeError, ValueError):
        return False
    if location_id <= 0:
        return False
    if location_id == JITA_STATION_ID:
        return True
    if location_id >= 100_000_000:
        # Player structures are only visible to characters with docking access.
        return False
    return get_station_system_id(location_id) == JITA_SYSTEM_ID
