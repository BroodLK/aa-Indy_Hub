"""Static EVE data lookups: local SDE tables first, CCP's SDE REST API second.

ESI stopped serving static ``/universe`` data (types, groups, stations, ...) at
compatibility date 2026-11-19. The local SDE answers nearly everything; the REST
API only covers IDs newer than the imported SDE build.
"""

from __future__ import annotations

# Standard Library
from collections.abc import Iterable
from pathlib import Path

# Third Party
import requests

# Django
from django.core.cache import cache

# Alliance Auth
from allianceauth.services.hooks import get_extension_logger

# AA Example App
from indy_hub.utils.http import USER_AGENT

logger = get_extension_logger(__name__)

SDE_API_URL = "https://sde.evetech.net/tranquility"
SDE_RECORD_CACHE_TTL_SECONDS = 24 * 60 * 60
SDE_MISSING_RECORD_CACHE_TTL_SECONDS = 60 * 60
_HEADERS = {"User-Agent": USER_AGENT}
_STATION_SYSTEM_IDS: dict[int, int] = {}


def fetch_sde_record(table: str, key: int) -> dict | None:
    """Return one SDE record from CCP's REST API, or None when unavailable."""
    cache_key = f"indy_hub:sde_record:{table}:{int(key)}"
    cached = cache.get(cache_key)
    if cached is not None:
        return cached or None

    try:
        response = requests.get(
            f"{SDE_API_URL}/latest/{table}/{int(key)}.json",
            headers=_HEADERS,
            timeout=10,
        )
        if response.status_code == 404:
            cache.set(cache_key, {}, SDE_MISSING_RECORD_CACHE_TTL_SECONDS)
            return None
        response.raise_for_status()
        record = response.json()
    except (requests.RequestException, ValueError) as exc:
        logger.warning("SDE lookup failed for %s/%s: %s", table, key, exc)
        return None

    if not isinstance(record, dict):
        return None
    cache.set(cache_key, record, SDE_RECORD_CACHE_TTL_SECONDS)
    return record


def download_sde_tables(tables: Iterable[str], folder: Path) -> str:
    """Download whole SDE tables as JSON Lines and return the release name.

    Every table comes from the same dated release, so a release published
    mid-download cannot mix two versions.
    """
    index_response = requests.get(
        f"{SDE_API_URL}/latest/", headers=_HEADERS, timeout=30
    )
    index_response.raise_for_status()
    index = index_response.json()

    folder.mkdir(parents=True, exist_ok=True)
    for table in tables:
        url = index["tables"][table]["jsonl"]["url"]
        with requests.get(url, headers=_HEADERS, timeout=60, stream=True) as response:
            response.raise_for_status()
            with (folder / f"{table}.jsonl").open("wb") as handle:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    handle.write(chunk)
    return str(index["release"])


def get_station_name(station_id: int) -> str | None:
    """Return an NPC station name from the local SDE."""
    # Alliance Auth (External Libs)
    from eve_sde.models import NPCStation

    name = (
        NPCStation.objects.filter(id=int(station_id))
        .values_list("name", flat=True)
        .first()
    )
    return str(name).strip() or None if name else None


def get_station_system_id(station_id: int) -> int | None:
    """Return the solar system ID of an NPC station."""
    station_id = int(station_id)
    if station_id in _STATION_SYSTEM_IDS:
        return _STATION_SYSTEM_IDS[station_id]

    # Alliance Auth (External Libs)
    from eve_sde.models import NPCStation

    system_id = (
        NPCStation.objects.filter(id=station_id)
        .values_list("solar_system_id", flat=True)
        .first()
    )
    if not system_id:
        record = fetch_sde_record("npcStations", station_id) or {}
        system_id = record.get("solarSystemID")
    if not system_id:
        return None
    _STATION_SYSTEM_IDS[station_id] = int(system_id)
    return int(system_id)


def get_type_info(type_ids: Iterable[int]) -> dict[int, dict]:
    """Return ``{type_id: {name, group_id, category_id}}`` for known types."""
    # Alliance Auth (External Libs)
    from eve_sde.models import ItemType

    wanted = {int(type_id) for type_id in type_ids if int(type_id or 0) > 0}
    result = {
        int(type_id): {
            "name": name,
            "group_id": group_id,
            "category_id": category_id,
        }
        for type_id, name, group_id, category_id in ItemType.objects.filter(
            id__in=wanted
        ).values_list("id", "name", "group_id", "group__category_id")
    }

    for type_id in wanted - result.keys():
        record = fetch_sde_record("types", type_id)
        if not record:
            continue
        group_id = record.get("groupID")
        group = (fetch_sde_record("groups", group_id) if group_id else None) or {}
        result[type_id] = {
            "name": (record.get("name") or {}).get("en") or str(type_id),
            "group_id": group_id,
            "category_id": group.get("categoryID"),
        }
    return result
