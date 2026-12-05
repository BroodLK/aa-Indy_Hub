"""Helpers for Reprocessing Services workflow."""

from __future__ import annotations

# Standard Library
import math
import re
from collections.abc import Iterable
from decimal import ROUND_FLOOR, Decimal
from functools import lru_cache

# Django
from django.db import connection, models
from django.utils import timezone

# Alliance Auth
from allianceauth.services.hooks import get_extension_logger

# AA Example App
# Local
from indy_hub.services.esi_client import shared_client
from indy_hub.services.fuzzwork import FuzzworkError, fetch_fuzzwork_prices
from indy_hub.utils.eve import get_type_name, get_type_volume

logger = get_extension_logger(__name__)

REPROCESSING_SKILLS_SCOPE = "esi-skills.read_skills.v1"
REPROCESSING_CLONES_SCOPE = "esi-clones.read_clones.v1"

# Core reprocessing skills
REPROCESSING_SKILL_TYPE_IDS = {
    "reprocessing": 3385,
    "reprocessing_efficiency": 3389,
    "scrapmetal_processing": 12196,
}

# Athanor / Tatara
ATHANOR_TYPE_IDS = {35835}
TATARA_TYPE_IDS = {35836}
SUPPORTED_STRUCTURE_TYPE_IDS = ATHANOR_TYPE_IDS | TATARA_TYPE_IDS

STRUCTURE_BONUS_BY_TYPE_ID: dict[int, Decimal] = {
    35835: Decimal("0.020"),  # Athanor structure modifier (Sm)
    35836: Decimal("0.055"),  # Tatara structure modifier (Sm)
}

STRUCTURE_LABEL_BY_TYPE_ID: dict[int, str] = {
    35835: "Athanor",
    35836: "Tatara",
}

REPROCESSING_RIG_PROFILES: list[dict[str, str | Decimal]] = [
    {
        "key": "none",
        "label": "No Reprocessing Rig",
        "bonus_percent": Decimal("0.000"),  # Rm
        "effect_label": "No rig modifier",
    },
    {
        "key": "ore_t1",
        "label": "Standup M-Set Ore Grading Processor I",
        "bonus_percent": Decimal("1.000"),  # Rm
        "effect_label": "Rm +1 (ore)",
    },
    {
        "key": "ore_t2",
        "label": "Standup M-Set Ore Grading Processor II",
        "bonus_percent": Decimal("3.000"),  # Rm
        "effect_label": "Rm +3 (ore)",
    },
    {
        "key": "moon_t1",
        "label": "Standup M-Set Moon Ore Grading Processor I",
        "bonus_percent": Decimal("1.000"),  # Rm
        "effect_label": "Rm +1 (moon ore)",
    },
    {
        "key": "moon_t2",
        "label": "Standup M-Set Moon Ore Grading Processor II",
        "bonus_percent": Decimal("3.000"),  # Rm
        "effect_label": "Rm +3 (moon ore)",
    },
]

_BEANCOUNTER_PATTERN_BONUSES: list[tuple[re.Pattern[str], Decimal]] = [
    (re.compile(r"rx-801", re.IGNORECASE), Decimal("1.000")),
    (re.compile(r"rx-802", re.IGNORECASE), Decimal("2.000")),
    (re.compile(r"rx-804", re.IGNORECASE), Decimal("4.000")),
    (re.compile(r"beancounter.*(?:\+|\s)(1(?:\\.0+)?)%"), Decimal("1.000")),
    (re.compile(r"beancounter.*(?:\+|\s)(2(?:\\.0+)?)%"), Decimal("2.000")),
    (re.compile(r"beancounter.*(?:\+|\s)(4(?:\\.0+)?)%"), Decimal("4.000")),
]


def _coerce_mapping(payload: object) -> dict:
    if payload is None:
        return {}
    if isinstance(payload, dict):
        return payload
    for attr in ("model_dump", "dict", "to_dict"):
        converter = getattr(payload, attr, None)
        if callable(converter):
            try:
                result = converter()
            except Exception:
                result = None
            if isinstance(result, dict):
                return result
    try:
        return dict(payload)
    except Exception:
        return {}


def _get_operation(resource_name: str, snake_name: str, camel_name: str):
    resource = getattr(shared_client.client, resource_name, None)
    if resource is None:
        return None
    operation = getattr(resource, snake_name, None) or getattr(
        resource, camel_name, None
    )
    return operation if callable(operation) else None


def _to_decimal(value) -> Decimal:
    try:
        return Decimal(str(value or 0))
    except Exception:
        return Decimal("0")


def _normalize_structure_modifier(raw_value: Decimal) -> Decimal:
    # Backwards compatibility for earlier snapshots that stored 2/4.
    if raw_value == Decimal("2"):
        return Decimal("0.020")
    if raw_value == Decimal("4"):
        return Decimal("0.055")
    if raw_value >= Decimal("1"):
        return raw_value / Decimal("100")
    return raw_value


def _normalize_rig_modifier(raw_value: Decimal) -> Decimal:
    # Backwards compatibility for earlier snapshots that stored 2/4.
    if raw_value == Decimal("2"):
        return Decimal("1.000")
    if raw_value == Decimal("4"):
        return Decimal("3.000")
    return raw_value


def infer_security_modifier(security_status: Decimal) -> Decimal:
    """Convert a system security status to Sec modifier from the Upwell formula."""
    value = _to_decimal(security_status)
    if value <= Decimal("0"):
        return Decimal("0.120")
    if value < Decimal("0.5"):
        return Decimal("0.060")
    return Decimal("0.000")


def _is_beancounter_implant(name: str) -> bool:
    normalized = str(name or "").lower()
    return "beancounter" in normalized or "rx-80" in normalized


def infer_beancounter_bonus_percent(implant_names: Iterable[str]) -> Decimal:
    best = Decimal("0.000")
    for implant_name in implant_names or []:
        text = str(implant_name or "")
        if not text:
            continue
        for pattern, bonus in _BEANCOUNTER_PATTERN_BONUSES:
            if pattern.search(text):
                if bonus > best:
                    best = bonus
                break
    return best


def fetch_character_skill_levels(
    character_id: int,
    *,
    force_refresh: bool = False,
) -> dict[int, dict[str, int]]:
    """Return character skills as {skill_id: {'active': int, 'trained': int}}."""
    _ = force_refresh
    return _fetch_corptools_skill_levels(int(character_id))


def _resolve_location_names(location_ids: list[int]) -> dict[int, str]:
    location_ids = [int(x) for x in location_ids if int(x) > 0]
    if not location_ids:
        return {}
    try:
        return shared_client.resolve_ids_to_names(location_ids)
    except Exception:
        return {}


def _get_corptools_character_audit(character_id: int):
    try:
        # Third Party
        from corptools.models.audits import CharacterAudit

        # Django
        from django.db.models import Q
    except Exception:
        return None
    try:
        return (
            CharacterAudit.objects.select_related("character")
            .filter(
                Q(character__character_id=int(character_id))
                | Q(character_id=int(character_id))
            )
            .first()
        )
    except Exception:
        return None


def _fetch_corptools_skill_levels(character_id: int) -> dict[int, dict[str, int]]:
    audit = _get_corptools_character_audit(int(character_id))
    if audit is None:
        return {}
    try:
        # Third Party
        from corptools.models.skills import Skill
    except Exception:
        return {}
    try:
        rows = Skill.objects.filter(character=audit).values_list(
            "skill_id",
            "active_skill_level",
            "trained_skill_level",
        )
    except Exception:
        return {}

    levels: dict[int, dict[str, int]] = {}
    for skill_id, active_skill_level, trained_skill_level in rows:
        try:
            sid = int(skill_id)
        except (TypeError, ValueError):
            continue
        if sid <= 0:
            continue
        levels[sid] = {
            "active": int(active_skill_level or 0),
            "trained": int(trained_skill_level or 0),
        }
    return levels


def _fetch_corptools_clone_options(character_id: int) -> list[dict[str, object]]:
    audit = _get_corptools_character_audit(int(character_id))
    if audit is None:
        return []
    try:
        # Third Party
        from corptools.models.clones import Implant, JumpClone
    except Exception:
        return []

    try:
        clones = list(
            JumpClone.objects.filter(character=audit)
            .select_related("location_name")
            .order_by("id")
        )
    except Exception:
        return []
    if not clones:
        return []

    implants_by_clone: dict[int, list[tuple[int, str]]] = {}
    try:
        implants = list(
            Implant.objects.filter(clone__in=clones).select_related("type_name")
        )
    except Exception:
        implants = []
    for implant in implants:
        try:
            clone_id_int = int(getattr(implant, "clone_id", 0) or 0)
            type_id_int = int(getattr(implant, "type_name_id", 0) or 0)
        except (TypeError, ValueError):
            continue
        if clone_id_int <= 0 or type_id_int <= 0:
            continue
        type_name_obj = getattr(implant, "type_name", None)
        type_name = ""
        for attr in ("name", "name_en", "name_en_us", "type_name"):
            type_name = str(getattr(type_name_obj, attr, "") or "").strip()
            if type_name:
                break
        if not type_name:
            type_name = str(get_type_name(type_id_int) or "")
        implants_by_clone.setdefault(clone_id_int, []).append((type_id_int, type_name))

    clone_rows: list[dict[str, object]] = []
    for idx, clone in enumerate(clones, start=1):
        try:
            row_clone_id = int(getattr(clone, "jump_clone_id", None) or 0)
        except (TypeError, ValueError):
            row_clone_id = 0
        try:
            location_id = int(getattr(clone, "location_id", None) or 0)
        except (TypeError, ValueError):
            location_id = 0

        if row_clone_id <= 0:
            row_clone_id = (
                location_id if location_id > 0 else int(getattr(clone, "id", 0) or 0)
            )

        location_name = ""
        location_obj = getattr(clone, "location_name", None)
        if location_obj is not None:
            location_name = str(
                getattr(location_obj, "location_name", "") or ""
            ).strip()

        implant_pairs = implants_by_clone.get(int(getattr(clone, "id", 0) or 0), [])
        implant_type_ids = [type_id for type_id, _ in implant_pairs if type_id > 0]
        implant_names = [name for _type_id, name in implant_pairs if name]
        beancounter_names = [n for n in implant_names if _is_beancounter_implant(n)]
        beancounter_bonus = infer_beancounter_bonus_percent(beancounter_names)

        clone_name = str(getattr(clone, "name", "") or "").strip()
        label = clone_name or f"Clone {idx}"
        if location_name:
            label = f"{label} - {location_name}"

        clone_rows.append(
            {
                "clone_id": int(row_clone_id or 0),
                "location_id": location_id if location_id > 0 else None,
                "implant_type_ids": implant_type_ids,
                "implant_names": implant_names,
                "beancounter_implants": beancounter_names,
                "beancounter_bonus_percent": beancounter_bonus,
                "clone_label": label,
                "location_name": location_name,
            }
        )

    return clone_rows


def fetch_character_clone_options(
    character_id: int,
    *,
    force_refresh: bool = False,
) -> list[dict[str, object]]:
    """Return clone options with implant names and inferred beancounter bonuses."""
    _ = force_refresh
    clone_rows = _fetch_corptools_clone_options(int(character_id))
    if not clone_rows:
        # Keep one selectable fallback option to avoid blocking signup UX.
        clone_rows = [
            {
                "clone_id": 0,
                "clone_label": "Active Clone",
                "location_id": None,
                "location_name": "",
                "implant_type_ids": [],
                "implant_names": [],
                "beancounter_implants": [],
                "beancounter_bonus_percent": Decimal("0.000"),
            }
        ]
    return clone_rows


def build_reprocessing_skill_snapshot(
    skill_levels: dict[int, dict[str, int]],
) -> dict[str, int]:
    """Extract core reprocessing-relevant skill levels from an ESI skill payload."""

    def _active(skill_id: int) -> int:
        entry = skill_levels.get(int(skill_id), {})
        if isinstance(entry, dict):
            return int(entry.get("active") or 0)
        return int(entry or 0)

    processing_level = 0
    for raw_skill_id, raw_level in (skill_levels or {}).items():
        try:
            skill_id = int(raw_skill_id)
        except (TypeError, ValueError):
            continue
        level = (
            int((raw_level or {}).get("active") or 0)
            if isinstance(raw_level, dict)
            else int(raw_level or 0)
        )
        if level <= 0:
            continue
        skill_name = str(get_type_name(skill_id) or "").lower()
        if (
            "processing" in skill_name
            and "reprocessing" not in skill_name
            and "efficiency" not in skill_name
        ):
            processing_level = max(processing_level, level)

    return {
        "reprocessing": _active(REPROCESSING_SKILL_TYPE_IDS["reprocessing"]),
        "reprocessing_efficiency": _active(
            REPROCESSING_SKILL_TYPE_IDS["reprocessing_efficiency"]
        ),
        "scrapmetal_processing": _active(
            REPROCESSING_SKILL_TYPE_IDS["scrapmetal_processing"]
        ),
        "processing": processing_level,
    }


def compute_estimated_yield_percent(
    *,
    skill_snapshot: dict[str, int],
    implant_bonus_percent: Decimal,
    structure_bonus_percent: Decimal,
    rig_bonus_percent: Decimal,
    security_bonus_percent: Decimal = Decimal("0.000"),
) -> Decimal:
    """Estimate net reprocessing yield percentage (taxes/fees excluded)."""
    # Upwell formula:
    # (50 + Rm) * (1 + Sec) * (1 + Sm) * (1 + R*0.03) * (1 + Re*0.02) * (1 + Op*0.02) * (1 + Im)
    rig_modifier = _normalize_rig_modifier(_to_decimal(rig_bonus_percent))
    structure_modifier = _normalize_structure_modifier(
        _to_decimal(structure_bonus_percent)
    )

    security_modifier = _to_decimal(security_bonus_percent)
    if security_modifier >= Decimal("1"):
        security_modifier = security_modifier / Decimal("100")
    if rig_modifier <= Decimal("0"):
        security_modifier = Decimal("0.000")

    implant_modifier = _to_decimal(implant_bonus_percent) / Decimal("100")
    reprocessing_level = Decimal(str(int(skill_snapshot.get("reprocessing", 0))))
    efficiency_level = Decimal(
        str(int(skill_snapshot.get("reprocessing_efficiency", 0)))
    )
    processing_level = Decimal(str(int(skill_snapshot.get("processing", 0))))

    total = (
        (Decimal("50.000") + rig_modifier)
        * (Decimal("1.000") + security_modifier)
        * (Decimal("1.000") + structure_modifier)
        * (Decimal("1.000") + (reprocessing_level * Decimal("0.03")))
        * (Decimal("1.000") + (efficiency_level * Decimal("0.02")))
        * (Decimal("1.000") + (processing_level * Decimal("0.02")))
        * (Decimal("1.000") + implant_modifier)
    )
    if total < Decimal("0"):
        total = Decimal("0")
    if total > Decimal("100"):
        total = Decimal("100")
    return total.quantize(Decimal("0.001"))


def _query_type_material_rows(type_id: int) -> list[tuple[int, int]]:
    """Return [(material_type_id, quantity)] using django-eveonline-sde models."""
    try:
        # Alliance Auth (External Libs)
        import eve_sde.models as sde_models
    except Exception:
        return []

    candidates = [
        ("TypeMaterial", ("eve_type_id", "material_eve_type_id", "quantity")),
        ("ItemTypeMaterial", ("eve_type_id", "material_eve_type_id", "quantity")),
        ("TypeMaterials", ("eve_type_id", "material_eve_type_id", "quantity")),
        ("TypeMaterial", ("type_id", "material_type_id", "quantity")),
        ("ItemTypeMaterial", ("type_id", "material_type_id", "quantity")),
        ("ItemTypeMaterials", ("item_type_id", "material_item_type_id", "quantity")),
        ("ItemTypeMaterials", ("item_type", "material_item_type", "quantity")),
    ]

    for model_name, (source_field, output_field, qty_field) in candidates:
        model = getattr(sde_models, model_name, None)
        if model is None:
            continue
        field_names = {field.name for field in model._meta.get_fields()}
        if source_field not in field_names or output_field not in field_names:
            continue
        if qty_field not in field_names:
            continue
        filters = {source_field: int(type_id)}
        rows = list(
            model.objects.filter(**filters).values_list(output_field, qty_field)
        )
        normalized: list[tuple[int, int]] = []
        for material_type_id, qty in rows:
            try:
                mid = int(material_type_id)
                quantity = int(qty or 0)
            except (TypeError, ValueError):
                continue
            if mid > 0 and quantity > 0:
                normalized.append((mid, quantity))
        if normalized:
            return normalized
    return []


def get_reprocessing_outputs_for_type(type_id: int) -> dict[int, int]:
    """Return reprocessing output materials for a source item type."""
    rows = _query_type_material_rows(int(type_id))
    outputs: dict[int, int] = {}
    for material_type_id, quantity in rows:
        outputs[int(material_type_id)] = outputs.get(int(material_type_id), 0) + int(
            quantity
        )
    return outputs


def get_reprocessing_portion_size(type_id: int) -> int:
    """Return reprocessing batch size (portion size) for a source item type."""
    try:
        # Alliance Auth (External Libs)
        import eve_sde.models as sde_models
    except Exception:
        return 1

    item_type_model = getattr(sde_models, "ItemType", None)
    if item_type_model is None:
        return 1
    try:
        raw_value = (
            item_type_model.objects.filter(id=int(type_id))
            .values_list("portion_size", flat=True)
            .first()
        )
        value = int(raw_value or 1)
    except Exception:
        value = 1
    return value if value > 0 else 1


ORE_CATEGORY_IDS = {25}

REPROCESSING_MARKET_GROUP_KEYWORDS = (
    "gas clouds",
    "gas cloud",
    "compressed gas",
    "ice products",
    "ice product",
    "minerals",
    "mineral",
    "raw materials",
    "raw material",
    "reaction materials",
    "reaction material",
)


def get_ore_type_ids(type_ids: Iterable[int]) -> set[int]:
    """Return the subset of ``type_ids`` that are ore, compressed ore, or raw materials.

    Matches asteroid category (25) OR names containing "Compressed" whose market
    group ancestry (up to 5 levels) includes valid raw material groups, OR items
    whose market group ancestry matches any of the industrial raw material groups:
        - Gas Clouds Materials
        - Ice Products
        - Minerals
        - Raw Materials (Standard Ores, Moon Ores, Ice Ores, Abyssal Materials, etc.)
        - Reaction Materials
    Excludes "Batch Compressed" and non-industrial items (modules, ships, rigs, drones, etc.).
    Returns empty when SDE isn't available.
    """
    cleaned: set[int] = set()
    for raw_id in type_ids or []:
        try:
            value = int(raw_id)
        except (TypeError, ValueError):
            continue
        if value > 0:
            cleaned.add(value)
    if not cleaned:
        return set()

    try:
        # Alliance Auth (External Libs)
        import eve_sde.models as sde_models
    except Exception:
        return set()

    item_type_model = getattr(sde_models, "ItemType", None)
    if item_type_model is None:
        return set()

    try:
        market_group_filter = models.Q()
        relation = "market_group"
        for _ in range(5):
            for kw in REPROCESSING_MARKET_GROUP_KEYWORDS:
                market_group_filter |= models.Q(**{f"{relation}__name__icontains": kw})
            relation = f"{relation}__parent_group"

        compressed_filter = (
            models.Q(name__icontains="Compressed")
            & ~models.Q(name__icontains="Batch Compressed")
            & (models.Q(group__category_id__in=ORE_CATEGORY_IDS) | market_group_filter)
        )
        combined_filter = (
            models.Q(group__category_id__in=ORE_CATEGORY_IDS)
            | market_group_filter
            | compressed_filter
        ) & ~models.Q(name__icontains="Batch Compressed")

        rows = (
            item_type_model.objects.filter(id__in=cleaned)
            .filter(combined_filter)
            .values_list("id", flat=True)
        )
        return {int(row) for row in rows}
    except Exception:
        return set()


def get_reprocessing_outputs_map(type_ids: Iterable[int]) -> dict[int, dict[int, int]]:
    """Return ``{source_type_id: {material_type_id: qty_per_portion}}`` for the given IDs.

    Only entries with at least one output are returned. Uses a single batched SDE
    query. Missing SDE data yields an empty map.
    """
    cleaned: set[int] = set()
    for raw_id in type_ids or []:
        try:
            value = int(raw_id)
        except (TypeError, ValueError):
            continue
        if value > 0:
            cleaned.add(value)
    if not cleaned:
        return {}

    try:
        # Alliance Auth (External Libs)
        import eve_sde.models as sde_models
    except Exception:
        return {}

    candidates = [
        ("TypeMaterial", ("eve_type_id", "material_eve_type_id", "quantity")),
        ("ItemTypeMaterial", ("eve_type_id", "material_eve_type_id", "quantity")),
        ("TypeMaterials", ("eve_type_id", "material_eve_type_id", "quantity")),
        ("TypeMaterial", ("type_id", "material_type_id", "quantity")),
        ("ItemTypeMaterial", ("type_id", "material_type_id", "quantity")),
        ("ItemTypeMaterials", ("item_type_id", "material_item_type_id", "quantity")),
        ("ItemTypeMaterials", ("item_type", "material_item_type", "quantity")),
    ]

    for model_name, (source_field, output_field, qty_field) in candidates:
        model = getattr(sde_models, model_name, None)
        if model is None:
            continue
        field_names = {field.name for field in model._meta.get_fields()}
        if (
            source_field not in field_names
            or output_field not in field_names
            or qty_field not in field_names
        ):
            continue
        try:
            rows = list(
                model.objects.filter(**{f"{source_field}__in": cleaned}).values_list(
                    source_field, output_field, qty_field
                )
            )
        except Exception:
            continue
        outputs_map: dict[int, dict[int, int]] = {}
        for source_id, material_id, quantity in rows:
            try:
                source_int = int(source_id)
                material_int = int(material_id)
                quantity_int = int(quantity or 0)
            except (TypeError, ValueError):
                continue
            if source_int <= 0 or material_int <= 0 or quantity_int <= 0:
                continue
            entry = outputs_map.setdefault(source_int, {})
            entry[material_int] = entry.get(material_int, 0) + quantity_int
        if outputs_map:
            return outputs_map
    return {}


def get_portion_size_map(type_ids: Iterable[int]) -> dict[int, int]:
    """Return ``{type_id: portion_size}`` for the given IDs in one SDE query.

    Missing SDE data or rows fall back to a portion size of 1.
    """
    cleaned: set[int] = set()
    for raw_id in type_ids or []:
        try:
            value = int(raw_id)
        except (TypeError, ValueError):
            continue
        if value > 0:
            cleaned.add(value)
    if not cleaned:
        return {}

    result: dict[int, int] = {tid: 1 for tid in cleaned}
    try:
        # Alliance Auth (External Libs)
        import eve_sde.models as sde_models
    except Exception:
        return result

    item_type_model = getattr(sde_models, "ItemType", None)
    if item_type_model is None:
        return result
    try:
        rows = item_type_model.objects.filter(id__in=cleaned).values_list(
            "id", "portion_size"
        )
    except Exception:
        return result

    for type_id, portion_size in rows:
        try:
            tid = int(type_id)
            size = int(portion_size or 1)
        except (TypeError, ValueError):
            continue
        result[tid] = size if size > 0 else 1
    return result


def _get_reprocessing_skill_attribute_ids() -> list[int]:
    try:
        # Alliance Auth (External Libs)
        import eve_sde.models as sde_models
    except Exception:
        return []

    attribute_model = getattr(sde_models, "DogmaAttribute", None)
    if attribute_model is None:
        return []

    try:
        rows = list(
            attribute_model.objects.filter(
                name__in=[
                    "reprocessingSkillTypeID",
                    "reprocessingSkillTypeId",
                ]
            ).values_list("id", flat=True)
        )
        if rows:
            return [int(x) for x in rows if int(x) > 0]
    except Exception:
        pass

    try:
        rows = list(
            attribute_model.objects.filter(name__icontains="reprocessing")
            .filter(name__icontains="skill")
            .filter(name__icontains="type")
            .values_list("id", flat=True)
        )
    except Exception:
        rows = []
    return [int(x) for x in rows if int(x) > 0]


@lru_cache(maxsize=4096)
def _get_reprocessing_item_context(type_id: int) -> dict[str, str]:
    context = {
        "type_name": str(get_type_name(int(type_id)) or "").strip(),
        "group_name": "",
        "category_name": "",
        "market_group_name": "",
    }

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    COALESCE(t.name_en, t.name, ''),
                    COALESCE(g.name_en, g.name, ''),
                    COALESCE(c.name_en, c.name, ''),
                    COALESCE(mg.name_en, mg.name, '')
                FROM eve_sde_itemtype t
                LEFT JOIN eve_sde_itemgroup g
                    ON g.id = t.group_id
                LEFT JOIN eve_sde_itemcategory c
                    ON c.id = g.category_id
                LEFT JOIN eve_sde_itemmarketgroup mg
                    ON mg.id = t.market_group_id
                WHERE t.id = %s
                """,
                [int(type_id)],
            )
            row = cursor.fetchone()
    except Exception:
        row = None

    if row:
        type_name, group_name, category_name, market_group_name = row
        if str(type_name or "").strip():
            context["type_name"] = str(type_name).strip()
        context["group_name"] = str(group_name or "").strip()
        context["category_name"] = str(category_name or "").strip()
        context["market_group_name"] = str(market_group_name or "").strip()

    return context


@lru_cache(maxsize=1)
def _get_processing_skill_candidates_from_sde() -> tuple[tuple[int, str], ...]:
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    t.id,
                    COALESCE(t.name_en, t.name, '')
                FROM eve_sde_itemtype t
                LEFT JOIN eve_sde_itemgroup g
                    ON g.id = t.group_id
                LEFT JOIN eve_sde_itemcategory c
                    ON c.id = g.category_id
                WHERE LOWER(COALESCE(t.name_en, t.name, '')) LIKE %s
                    AND LOWER(COALESCE(c.name_en, c.name, '')) LIKE %s
                ORDER BY t.id
                """,
                ["% processing", "%skill%"],
            )
            rows = cursor.fetchall()
    except Exception:
        rows = []

    normalized: list[tuple[int, str]] = []
    seen: set[int] = set()
    for raw_skill_id, raw_name in rows:
        try:
            skill_id = int(raw_skill_id)
        except (TypeError, ValueError):
            continue
        skill_name = str(raw_name or "").strip()
        if skill_id <= 0 or not skill_name or skill_id in seen:
            continue
        seen.add(skill_id)
        normalized.append((skill_id, skill_name))
    return tuple(normalized)


def _normalize_processing_text(value: str) -> str:
    return re.sub(
        r"\s+", " ", re.sub(r"[^a-z0-9]+", " ", str(value or "").lower())
    ).strip()


def _extract_processing_subject(skill_name: str) -> str:
    normalized = re.sub(
        r"\s+processing$", "", str(skill_name or "").strip(), flags=re.IGNORECASE
    )
    return normalized.strip()


def _iter_processing_skill_candidates(
    skill_levels_by_id: dict[int, int] | None,
) -> list[tuple[int, str]]:
    candidates = list(_get_processing_skill_candidates_from_sde())
    seen = {skill_id for skill_id, _skill_name in candidates}

    for raw_skill_id in skill_levels_by_id or {}:
        try:
            skill_id = int(raw_skill_id)
        except (TypeError, ValueError):
            continue
        if skill_id <= 0 or skill_id in seen:
            continue
        skill_name = str(get_type_name(skill_id) or "").strip()
        if not skill_name:
            continue
        seen.add(skill_id)
        candidates.append((skill_id, skill_name))

    return candidates


def _infer_processing_skill_type_id_for_item(
    *,
    type_id: int,
    skill_levels_by_id: dict[int, int] | None,
) -> int | None:
    context = _get_reprocessing_item_context(int(type_id))
    context_texts = [
        _normalize_processing_text(context.get("type_name", "")),
        _normalize_processing_text(context.get("group_name", "")),
        _normalize_processing_text(context.get("category_name", "")),
        _normalize_processing_text(context.get("market_group_name", "")),
    ]
    context_texts = [text for text in context_texts if text]

    if not context_texts:
        return None

    best_skill_id: int | None = None
    best_score = -1
    for skill_id, skill_name in _iter_processing_skill_candidates(skill_levels_by_id):
        normalized_skill_name = _normalize_processing_text(skill_name)
        if (
            "processing" not in normalized_skill_name
            or "reprocessing" in normalized_skill_name
            or "efficiency" in normalized_skill_name
        ):
            continue

        subject = _normalize_processing_text(_extract_processing_subject(skill_name))
        if not subject:
            continue

        if not any(
            text == subject
            or text.endswith(f" {subject}")
            or f" {subject} " in f" {text} "
            for text in context_texts
        ):
            continue

        score = len(subject.split())
        if score > best_score:
            best_skill_id = int(skill_id)
            best_score = score

    return best_skill_id


@lru_cache(maxsize=4096)
def resolve_processing_skill_type_id_for_item(type_id: int) -> int | None:
    """Best-effort lookup of the specific processing skill type ID for an item type."""
    try:
        # Alliance Auth (External Libs)
        import eve_sde.models as sde_models
    except Exception:
        return None

    dogma_model = getattr(sde_models, "TypeDogma", None)
    if dogma_model is None:
        return None

    attribute_ids = _get_reprocessing_skill_attribute_ids()
    if not attribute_ids:
        return None
    try:
        value = (
            dogma_model.objects.filter(
                item_type_id=int(type_id),
                dogma_attribute_id__in=attribute_ids,
            )
            .values_list("value", flat=True)
            .first()
        )
    except Exception:
        return None
    try:
        skill_type_id = int(float(value))
    except (TypeError, ValueError):
        return None
    return skill_type_id if skill_type_id > 0 else None


def resolve_processing_skill_level_for_item(
    *,
    type_id: int,
    skill_levels_by_id: dict[int, int] | None,
    fallback_level: int = 0,
) -> int:
    normalized_skill_levels = skill_levels_by_id or {}
    required_skill_type_id = resolve_processing_skill_type_id_for_item(int(type_id))
    if not required_skill_type_id:
        required_skill_type_id = _infer_processing_skill_type_id_for_item(
            type_id=int(type_id),
            skill_levels_by_id=normalized_skill_levels,
        )
    if required_skill_type_id:
        if not normalized_skill_levels:
            return int(fallback_level or 0)
        return int(normalized_skill_levels.get(int(required_skill_type_id), 0) or 0)
    return int(fallback_level or 0)


def compute_profile_yield_for_type(
    profile: object,
    type_id: int,
) -> Decimal:
    """Compute estimated yield percent for a specific item type using a reprocessor profile."""
    if not profile:
        return Decimal("84.2")

    profile_skill_map = (
        getattr(profile, "skill_levels", {})
        if isinstance(getattr(profile, "skill_levels", None), dict)
        else {}
    )
    raw_skill_levels_by_id = profile_skill_map.get("skill_levels_by_id") or {}
    skill_levels_by_id: dict[int, int] = {}
    if isinstance(raw_skill_levels_by_id, dict):
        for raw_skill_id, raw_level in raw_skill_levels_by_id.items():
            try:
                skill_id = int(raw_skill_id)
                level = int(raw_level or 0)
            except (TypeError, ValueError):
                continue
            if skill_id > 0 and level > 0:
                skill_levels_by_id[skill_id] = level

    fallback_processing = int(
        getattr(profile, "processing_skill_level", 0)
        or profile_skill_map.get("processing")
        or 0
    )
    processing_level = resolve_processing_skill_level_for_item(
        type_id=int(type_id),
        skill_levels_by_id=skill_levels_by_id,
        fallback_level=fallback_processing,
    )

    security_bonus_percent = _to_decimal(
        profile_skill_map.get("security_bonus_percent")
    )

    rig_bonus_percent = _to_decimal(
        getattr(profile, "rig_bonus_percent", Decimal("0.000"))
    )
    rig_key = str(getattr(profile, "rig_profile_key", "") or "").lower()
    if rig_bonus_percent > Decimal("0") and rig_key and rig_key != "none":
        context = _get_reprocessing_item_context(int(type_id))
        context_str = " ".join(
            [
                context.get("type_name", ""),
                context.get("group_name", ""),
                context.get("market_group_name", ""),
                context.get("category_name", ""),
            ]
        ).lower()
        is_moon_item = "moon" in context_str
        if "moon" in rig_key and not is_moon_item:
            rig_bonus_percent = Decimal("0.000")
        elif "ore" in rig_key and is_moon_item:
            rig_bonus_percent = Decimal("0.000")

    return compute_estimated_yield_percent(
        skill_snapshot={
            "reprocessing": int(
                getattr(profile, "reprocessing_skill_level", 0)
                or profile_skill_map.get("reprocessing")
                or 0
            ),
            "reprocessing_efficiency": int(
                getattr(profile, "reprocessing_efficiency_level", 0)
                or profile_skill_map.get("reprocessing_efficiency")
                or 0
            ),
            "processing": int(processing_level),
            "scrapmetal_processing": int(
                profile_skill_map.get("scrapmetal_processing") or 0
            ),
        },
        implant_bonus_percent=_to_decimal(
            getattr(profile, "beancounter_bonus_percent", Decimal("0.000"))
        ),
        structure_bonus_percent=_to_decimal(
            getattr(profile, "structure_bonus_percent", Decimal("0.000"))
        ),
        rig_bonus_percent=rig_bonus_percent,
        security_bonus_percent=security_bonus_percent,
    )


def compute_profile_yields_for_types(
    profile: object,
    type_ids: Iterable[int],
) -> dict[int, Decimal]:
    """Compute yield percentages for multiple item types for a reprocessor profile."""
    return {
        int(tid): compute_profile_yield_for_type(profile, int(tid))
        for tid in type_ids
        if int(tid) > 0
    }


def get_available_reprocessor_profiles_for_user(user: object) -> list[dict]:
    """Retrieve all reprocessor character profiles available to a user.

    Includes:
    - User's own profiles (approval status regardless, 0% fee)
    - Approved public service profiles (is_available=True, profile margin fee)
    """
    # AA Example App
    from indy_hub.models import ReprocessingServiceProfile

    profiles: list[dict] = []
    seen_profile_ids = set()

    if user and getattr(user, "is_authenticated", False):
        own_qs = ReprocessingServiceProfile.objects.filter(user=user).order_by(
            "character_name"
        )
        for profile in own_qs:
            seen_profile_ids.add(profile.id)
            profiles.append(
                {
                    "id": profile.id,
                    "character_id": profile.character_id,
                    "character_name": profile.character_name,
                    "is_own": True,
                    "margin_percent": float(profile.margin_percent or 0),
                    "effective_fee_percent": 0.0,
                    "estimated_yield_percent": float(
                        profile.estimated_yield_percent or 0
                    ),
                    "structure_name": profile.structure_name or "",
                    "structure_location_name": profile.structure_location_name or "",
                    "rig_profile_name": profile.rig_profile_name or "",
                    "approval_status": profile.approval_status,
                    "is_available": profile.is_available,
                }
            )

    public_qs = (
        ReprocessingServiceProfile.objects.filter(
            approval_status=ReprocessingServiceProfile.ApprovalStatus.APPROVED,
            is_available=True,
            admin_force_unavailable=False,
        )
        .exclude(id__in=seen_profile_ids)
        .order_by("character_name")
    )
    for profile in public_qs:
        profiles.append(
            {
                "id": profile.id,
                "character_id": profile.character_id,
                "character_name": profile.character_name,
                "is_own": False,
                "margin_percent": float(profile.margin_percent or 0),
                "effective_fee_percent": float(profile.margin_percent or 0),
                "estimated_yield_percent": float(profile.estimated_yield_percent or 0),
                "structure_name": profile.structure_name or "",
                "structure_location_name": profile.structure_location_name or "",
                "rig_profile_name": profile.rig_profile_name or "",
                "approval_status": profile.approval_status,
                "is_available": profile.is_available,
            }
        )

    return profiles


def build_reprocessing_estimate(
    *,
    input_items: list[dict[str, int]],
    yield_percent: Decimal,
    margin_percent: Decimal,
    yield_percent_by_type: dict[int, Decimal] | None = None,
) -> dict[str, object]:
    """Compute expected outputs, value, and reward from submitted source items."""
    expected_outputs: dict[int, int] = {}
    unsupported_inputs: list[dict[str, int]] = []

    for row in input_items:
        try:
            source_type_id = int(row.get("type_id") or 0)
            source_qty = int(row.get("quantity") or 0)
        except (TypeError, ValueError):
            continue
        if source_type_id <= 0 or source_qty <= 0:
            continue
        output_map = get_reprocessing_outputs_for_type(source_type_id)
        if not output_map:
            unsupported_inputs.append(
                {"type_id": source_type_id, "quantity": source_qty}
            )
            continue
        type_yield_percent = _to_decimal(
            (yield_percent_by_type or {}).get(int(source_type_id), yield_percent)
        )
        type_yield_ratio = type_yield_percent / Decimal("100")
        if type_yield_ratio < Decimal("0"):
            type_yield_ratio = Decimal("0")
        portion_size = max(int(get_reprocessing_portion_size(source_type_id)), 1)
        processable_portions = source_qty // portion_size
        if processable_portions <= 0:
            continue
        for output_type_id, output_qty_per_unit in output_map.items():
            refined_quantity = (
                _to_decimal(processable_portions)
                * _to_decimal(output_qty_per_unit)
                * type_yield_ratio
            ).quantize(Decimal("1"), rounding=ROUND_FLOOR)
            refined_int = max(int(refined_quantity), 0)
            expected_outputs[int(output_type_id)] = (
                expected_outputs.get(int(output_type_id), 0) + refined_int
            )

    output_type_ids = sorted(expected_outputs.keys())
    try:
        price_map = fetch_fuzzwork_prices(output_type_ids, timeout=15)
    except FuzzworkError:
        price_map = {}

    output_rows: list[dict[str, object]] = []
    total_value = Decimal("0.00")
    for output_type_id in output_type_ids:
        quantity = int(expected_outputs.get(output_type_id, 0))
        if quantity <= 0:
            continue
        type_prices = price_map.get(int(output_type_id), {})
        unit_price = _to_decimal(type_prices.get("sell", 0)).quantize(Decimal("0.01"))
        total_row_value = (_to_decimal(quantity) * unit_price).quantize(Decimal("0.01"))
        total_value += total_row_value
        output_rows.append(
            {
                "type_id": int(output_type_id),
                "type_name": get_type_name(int(output_type_id)),
                "expected_quantity": int(quantity),
                "unit_price": unit_price,
                "total_value": total_row_value,
            }
        )

    # EVE contracts effectively operate in whole ISK; floor to avoid false mismatches.
    reward_isk = (
        total_value * (_to_decimal(margin_percent) / Decimal("100"))
    ).quantize(Decimal("1"), rounding=ROUND_FLOOR)

    return {
        "outputs": output_rows,
        "unsupported_inputs": unsupported_inputs,
        "total_output_value": total_value.quantize(Decimal("0.01")),
        "reward_isk": reward_isk,
    }


def aggregate_contract_items_by_type(
    contract_items: Iterable[object],
) -> dict[int, int]:
    aggregated: dict[int, int] = {}
    for contract_item in contract_items:
        is_included = bool(getattr(contract_item, "is_included", False))
        if not is_included:
            continue
        try:
            type_id = int(getattr(contract_item, "type_id", 0) or 0)
            quantity = int(getattr(contract_item, "quantity", 0) or 0)
        except (TypeError, ValueError):
            continue
        if type_id <= 0 or quantity <= 0:
            continue
        aggregated[type_id] = aggregated.get(type_id, 0) + quantity
    return aggregated


def contract_items_match_exact(
    *,
    contract_items: Iterable[object],
    expected_by_type: dict[int, int],
) -> bool:
    expected = {
        int(k): int(v) for k, v in (expected_by_type or {}).items() if int(v) > 0
    }
    actual = aggregate_contract_items_by_type(contract_items)
    return actual == expected


def contract_items_match_with_tolerance(
    *,
    contract_items: Iterable[object],
    expected_by_type: dict[int, int],
    tolerance_percent: Decimal = Decimal("1.00"),
) -> tuple[bool, list[str]]:
    """Validate contract items with tolerance and no substitutions."""
    expected = {
        int(k): int(v) for k, v in (expected_by_type or {}).items() if int(v) > 0
    }
    actual = aggregate_contract_items_by_type(contract_items)
    errors: list[str] = []

    expected_types = set(expected.keys())
    actual_types = set(actual.keys())
    if expected_types != actual_types:
        missing = sorted(expected_types - actual_types)
        extras = sorted(actual_types - expected_types)
        if missing:
            errors.append(
                "Missing types: "
                + ", ".join(get_type_name(type_id) for type_id in missing)
            )
        if extras:
            errors.append(
                "Unexpected types: "
                + ", ".join(get_type_name(type_id) for type_id in extras)
            )
        return False, errors

    tolerance_ratio = _to_decimal(tolerance_percent) / Decimal("100")
    for type_id in sorted(expected_types):
        expected_qty = int(expected.get(type_id, 0))
        actual_qty = int(actual.get(type_id, 0))
        max_delta = max(
            1, int(math.ceil(float(_to_decimal(expected_qty) * tolerance_ratio)))
        )
        delta = abs(actual_qty - expected_qty)
        if delta > max_delta:
            errors.append(
                f"{get_type_name(type_id)} quantity mismatch: expected {expected_qty:,}, "
                f"actual {actual_qty:,} (allowed +/- {max_delta:,})"
            )

    return (len(errors) == 0), errors


def clear_compressed_ore_cache():
    """Clear all entries from the CompressedOreCache."""
    # AA Example App
    from indy_hub.models import CompressedOreCache

    count = CompressedOreCache.objects.count()
    CompressedOreCache.objects.all().delete()
    logger.info(f"Cleared {count} entries from CompressedOreCache")
    return count


ASTEROID_CATEGORY_ID = 25
COMPRESSED_ORE_CACHE_LOAD_COMMAND = (
    "python manage.py indy_hub_load_compressed_ore_cache"
)


def _compressed_ore_market_group_filter(*, max_depth: int = 4) -> models.Q:
    """Match only market-group ancestry that represents compressed ore/resources."""
    relation = "market_group"
    market_group_filter = models.Q()
    for _ in range(max_depth):
        market_group_filter |= models.Q(
            **{f"{relation}__name__icontains": "compressed"}
        ) & models.Q(**{f"{relation}__name__icontains": "ore"})
        relation = f"{relation}__parent_group"
    return market_group_filter


def _compressed_ore_type_filter() -> models.Q:
    """Match compressed ore-like resources while excluding compressed modules."""
    return (
        models.Q(name__icontains="Compressed")
        & ~models.Q(name__icontains="Batch Compressed")
        & (
            models.Q(group__category_id=ASTEROID_CATEGORY_ID)
            | _compressed_ore_market_group_filter()
        )
    )


def _populate_compressed_ore_cache() -> tuple[bool, str]:
    """
    Populate the CompressedOreCache with all compressed ore reprocessing data.
    Clears existing cache first to ensure clean data.

    Returns:
        Tuple of (success, status_message)
    """
    # AA Example App
    from indy_hub.models import CompressedOreCache

    # Clear existing cache to remove any bad data
    clear_compressed_ore_cache()

    try:
        # Alliance Auth (External Libs)
        import eve_sde.models as sde_models
    except Exception as e:
        return False, f"EVE SDE not available: {e}"

    item_type_model = getattr(sde_models, "ItemType", None)
    if not item_type_model:
        return False, "ItemType model not found"
    try:
        if not item_type_model.objects.exists():
            return (
                False,
                "EVE SDE item data is empty. Run `python manage.py esde_load_sde` in your Alliance Auth installation.",
            )
    except Exception:
        pass

    item_type_materials_model = getattr(sde_models, "ItemTypeMaterials", None)
    try:
        if (
            item_type_materials_model is not None
            and not item_type_materials_model.objects.exists()
        ):
            return (
                False,
                "EVE SDE reprocessing material data is empty. Run `python manage.py esde_load_sde` in your Alliance Auth installation.",
            )
    except Exception:
        pass

    # Find all compressed ores/resources using the SDE item category first.
    # Category 25 (Asteroid) covers ore, moon ore, and ice while excluding modules.
    # Market-group ancestry remains as a fallback because SDE layouts vary.
    try:
        compressed_ore_types = list(
            item_type_model.objects.filter(published=True)
            .filter(_compressed_ore_type_filter())
            .values_list("id", "name")
        )
    except Exception as e:
        return False, f"Failed to query compressed ores: {e}"

    if not compressed_ore_types:
        return False, "No compressed ores found"

    logger.info(f"Found {len(compressed_ore_types)} potential compressed ore types")

    # Get reprocessing data for all compressed ores
    # Only keep items that actually reprocess to minerals
    MINERAL_TYPE_IDS = {
        34,  # Tritanium
        35,  # Pyerite
        36,  # Mexallon
        37,  # Isogen
        38,  # Nocxium
        39,  # Zydrine
        40,  # Megacyte
        11399,  # Morphite
    }
    ore_count = 0

    for ore_type_id, ore_name in compressed_ore_types:
        outputs = get_reprocessing_outputs_for_type(ore_type_id)
        if outputs:
            # Check if this item reprocesses to minerals
            if any(mineral_id in MINERAL_TYPE_IDS for mineral_id in outputs.keys()):
                CompressedOreCache.objects.update_or_create(
                    ore_type_id=ore_type_id,
                    defaults={
                        "ore_name": ore_name,
                        "reprocessing_outputs": outputs,
                        "cache_version": CompressedOreCache.CACHE_VERSION,
                    },
                )
                ore_count += 1
            else:
                logger.debug(f"Skipping {ore_name} - doesn't reprocess to minerals")

    logger.info(f"Populated cache with {ore_count} actual compressed ores")

    if ore_count == 0:
        return False, "No valid compressed ores found that reprocess to minerals"

    return True, f"Populated cache with {ore_count} compressed ores"


def _update_compressed_ore_prices() -> tuple[bool, str]:
    """
    Update prices for all compressed ores in the cache.

    Returns:
        Tuple of (success, status_message)
    """
    # AA Example App
    from indy_hub.models import CompressedOreCache

    ore_type_ids = list(
        CompressedOreCache.objects.values_list("ore_type_id", flat=True)
    )

    if not ore_type_ids:
        return False, "No ores in cache to update prices for"

    try:
        price_map = fetch_fuzzwork_prices(ore_type_ids, timeout=10)
        updated_at = timezone.now()

        # Update every cached ore so missing-market items get an explicit zero
        # price and a fresh timestamp rather than staying perpetually stale.
        for ore_type_id in ore_type_ids:
            prices = price_map.get(ore_type_id, {})
            CompressedOreCache.objects.filter(ore_type_id=ore_type_id).update(
                buy_price=_to_decimal(prices.get("buy", 0)),
                sell_price=_to_decimal(prices.get("sell", 0)),
                pricing_data_updated=updated_at,
            )

        return True, f"Updated prices for {len(ore_type_ids)} compressed ores"
    except Exception as e:
        logger.warning(f"Failed to update prices: {e}")
        return False, f"Failed to update prices: {e}"


def _solve_dual_simplex_lp(
    mineral_ids: list[int],
    demands: list[float],
    ores_yields: list[dict[int, float]],
    weights: list[float],
) -> tuple[float, list[float]]:
    """Solve continuous LP relaxation of the ore selection problem via Dual Simplex.

    Minimizes sum(weights[j] * x[j]) subject to:
        sum(yield[j][i] * x[j]) >= demand[i] for each mineral i
        x[j] >= 0

    Returns (optimal_lower_bound, primal_x_values).
    """
    m_count = len(mineral_ids)
    n_count = len(ores_yields)
    if m_count == 0 or n_count == 0:
        return 0.0, [0.0] * n_count

    # Tableau dimensions: (n_count + 1) rows, (m_count + n_count + 1) columns
    tableau = [[0.0] * (m_count + n_count + 1) for _ in range(n_count + 1)]
    for j in range(n_count):
        for i, mid in enumerate(mineral_ids):
            tableau[j][i] = float(ores_yields[j].get(mid, 0.0))
        tableau[j][m_count + j] = 1.0  # slack variable s_j
        tableau[j][m_count + n_count] = float(weights[j])  # RHS w_j

    for i, mid in enumerate(mineral_ids):
        tableau[n_count][i] = -float(demands[i])
    tableau[n_count][m_count + n_count] = 0.0  # Objective RHS

    basis = [m_count + j for j in range(n_count)]
    max_pivots = max(100, (n_count + m_count) * 4)
    pivots = 0
    eps = 1e-9

    while pivots < max_pivots:
        pivots += 1
        entering_col = -1
        min_rc = -eps
        for c in range(m_count + n_count):
            if tableau[n_count][c] < min_rc:
                min_rc = tableau[n_count][c]
                entering_col = c

        if entering_col == -1:
            # Optimal dual reached
            break

        # Minimum ratio test for leaving row
        leaving_row = -1
        min_ratio = float("inf")
        for r in range(n_count):
            val = tableau[r][entering_col]
            if val > eps:
                rhs = tableau[r][m_count + n_count]
                ratio = max(0.0, rhs) / val
                if ratio < min_ratio - eps or (
                    abs(ratio - min_ratio) <= eps
                    and (leaving_row == -1 or basis[r] > basis[leaving_row])
                ):
                    min_ratio = ratio
                    leaving_row = r

        if leaving_row == -1:
            # Dual unbounded => primal infeasible
            break

        # Pivot on (leaving_row, entering_col)
        pivot_val = tableau[leaving_row][entering_col]
        for c in range(m_count + n_count + 1):
            tableau[leaving_row][c] /= pivot_val
        basis[leaving_row] = entering_col

        for r in range(n_count + 1):
            if r != leaving_row:
                factor = tableau[r][entering_col]
                if abs(factor) > 1e-12:
                    for c in range(m_count + n_count + 1):
                        tableau[r][c] -= factor * tableau[leaving_row][c]

    opt_obj = max(0.0, tableau[n_count][m_count + n_count])
    primal_x = [max(0.0, tableau[n_count][m_count + j]) for j in range(n_count)]
    return opt_obj, primal_x


def _solve_optimal_compressed_ore_portions(
    *,
    mineral_demands: dict[int, int],
    ore_portion_data: dict[int, dict[str, object]],
    optimization_strategy: str = "cost",
    facility_tax_percent: Decimal = Decimal("0.00"),
    reclaim_byproducts: bool = False,
    mineral_prices: dict[int, Decimal] | None = None,
) -> dict[int, int]:
    """Find the optimal integer portion allocations of compressed ores to satisfy mineral demands."""
    ore_ids = list(ore_portion_data.keys())
    if not ore_ids or not mineral_demands:
        return {}

    tax_multiplier = 1.0 + float(facility_tax_percent or Decimal("0.00")) / 100.0
    mineral_prices_map = {
        int(k): float(v or Decimal("0.00")) for k, v in (mineral_prices or {}).items()
    }

    # Evaluate a portion allocation dictionary {ore_id: portions}
    def eval_candidate(portions: dict[int, int]) -> tuple[bool, float, float]:
        tot_produced: dict[int, float] = {mid: 0.0 for mid in mineral_demands}
        total_gross_cost = 0.0
        total_volume = 0.0

        for oid, count in portions.items():
            if count <= 0:
                continue
            pdata = ore_portion_data[oid]
            cost_p = float(pdata["cost_per_portion"])
            vol_p = float(pdata["vol_per_portion"])
            total_gross_cost += count * cost_p * tax_multiplier
            total_volume += count * vol_p
            for mid, ref_qty in pdata["refined_per_portion"].items():
                if mid in tot_produced:
                    tot_produced[mid] += count * float(ref_qty)

        # Check feasibility
        is_feasible = True
        for mid, dem in mineral_demands.items():
            # Floor-quantized yield check
            if math.floor(tot_produced.get(mid, 0.0) + 1e-9) < dem:
                is_feasible = False
                break

        if optimization_strategy == "volume":
            score = total_volume
        elif reclaim_byproducts:
            excess_val = sum(
                max(0.0, math.floor(tot_produced.get(mid, 0.0)) - dem)
                * mineral_prices_map.get(mid, 0.0)
                for mid, dem in mineral_demands.items()
            )
            score = max(0.0, total_gross_cost - excess_val)
        else:
            score = total_gross_cost

        return is_feasible, score, total_gross_cost

    # 1. Greedy solver to guarantee an initial feasible integer solution
    remaining_minerals = {int(k): int(v) for k, v in mineral_demands.items()}
    greedy_portions: dict[int, int] = {}
    max_iter = max(20, len(remaining_minerals) * 10)
    it = 0

    while any(qty > 0 for qty in remaining_minerals.values()) and it < max_iter:
        it += 1
        best_oid = None
        best_efficiency = None

        for oid, pdata in ore_portion_data.items():
            refined_p = pdata["refined_per_portion"]
            cost_p = float(pdata["cost_per_portion"])
            vol_p = float(pdata["vol_per_portion"])
            weight_p = (
                vol_p
                if optimization_strategy == "volume"
                else (cost_p * tax_multiplier)
            )

            need_cov = 0.0
            for mid, prod_qty in refined_p.items():
                rem = remaining_minerals.get(mid, 0)
                if rem > 0:
                    need_cov += min(float(rem), float(prod_qty))

            if need_cov <= 0:
                continue

            efficiency = weight_p / need_cov
            if best_efficiency is None or efficiency < best_efficiency:
                best_efficiency = efficiency
                best_oid = oid

        if best_oid is None:
            break

        best_pdata = ore_portion_data[best_oid]
        best_refined = best_pdata["refined_per_portion"]

        rel_counts = []
        for mid, prod_qty in best_refined.items():
            rem = remaining_minerals.get(mid, 0)
            if rem > 0 and float(prod_qty) > 0:
                needed = math.ceil(float(rem) / float(prod_qty))
                if needed > 0:
                    rel_counts.append(needed)

        if not rel_counts:
            break

        portions_to_add = max(1, min(rel_counts))
        greedy_portions[best_oid] = greedy_portions.get(best_oid, 0) + portions_to_add

        for mid, ref_qty in best_refined.items():
            refined_amt = int(math.floor(float(ref_qty) * portions_to_add))
            if mid in remaining_minerals:
                remaining_minerals[mid] = max(0, remaining_minerals[mid] - refined_amt)

    is_g_feasible, best_score, _ = eval_candidate(greedy_portions)
    best_portions = dict(greedy_portions)

    # 2. Linear Programming (LP) Relaxation via Dual Simplex
    mineral_ids = list(mineral_demands.keys())
    demands = [float(mineral_demands[mid]) for mid in mineral_ids]
    ores_yields = [
        {
            mid: float(ore_portion_data[oid]["refined_per_portion"].get(mid, 0.0))
            for mid in mineral_ids
        }
        for oid in ore_ids
    ]
    if optimization_strategy == "volume":
        weights = [float(ore_portion_data[oid]["vol_per_portion"]) for oid in ore_ids]
    else:
        weights = [
            float(ore_portion_data[oid]["cost_per_portion"]) * tax_multiplier
            for oid in ore_ids
        ]

    lp_bound, primal_x = _solve_dual_simplex_lp(
        mineral_ids, demands, ores_yields, weights
    )

    # Candidate A: Direct ceiling of non-zero LP variables
    ceil_candidate: dict[int, int] = {}
    for idx, oid in enumerate(ore_ids):
        val = primal_x[idx]
        if val > 1e-6:
            ceil_candidate[oid] = math.ceil(val - 1e-9)

    is_c_feas, score_c, _ = eval_candidate(ceil_candidate)
    if is_c_feas and (not is_g_feasible or score_c < best_score):
        best_score = score_c
        best_portions = dict(ceil_candidate)
        is_g_feasible = True

    # Candidate B: Floor non-zero LP variables and greedily satisfy any residual deficits
    floor_candidate: dict[int, int] = {}
    rem_from_floor = dict(mineral_demands)
    for idx, oid in enumerate(ore_ids):
        val = primal_x[idx]
        if val >= 1.0:
            fl_val = int(math.floor(val))
            floor_candidate[oid] = fl_val
            for mid, ref_qty in ore_portion_data[oid]["refined_per_portion"].items():
                if mid in rem_from_floor:
                    rem_from_floor[mid] = max(
                        0,
                        rem_from_floor[mid] - int(math.floor(float(ref_qty) * fl_val)),
                    )

    if any(q > 0 for q in rem_from_floor.values()):
        # Greedily satisfy residual
        res_portions = dict(floor_candidate)
        it_res = 0
        while any(q > 0 for q in rem_from_floor.values()) and it_res < 20:
            it_res += 1
            b_oid = None
            b_eff = None
            for oid, pdata in ore_portion_data.items():
                refined_p = pdata["refined_per_portion"]
                cost_p = float(pdata["cost_per_portion"])
                vol_p = float(pdata["vol_per_portion"])
                w_p = (
                    vol_p
                    if optimization_strategy == "volume"
                    else (cost_p * tax_multiplier)
                )
                need_c = sum(
                    min(float(rem_from_floor.get(mid, 0)), float(pq))
                    for mid, pq in refined_p.items()
                    if rem_from_floor.get(mid, 0) > 0
                )
                if need_c <= 0:
                    continue
                eff = w_p / need_c
                if b_eff is None or eff < b_eff:
                    b_eff = eff
                    b_oid = oid
            if b_oid is None:
                break
            b_refined = ore_portion_data[b_oid]["refined_per_portion"]
            counts = [
                math.ceil(float(rem_from_floor[m]) / float(pq))
                for m, pq in b_refined.items()
                if rem_from_floor.get(m, 0) > 0 and float(pq) > 0
            ]
            if not counts:
                break
            add_p = max(1, min(counts))
            res_portions[b_oid] = res_portions.get(b_oid, 0) + add_p
            for m, pq in b_refined.items():
                if m in rem_from_floor:
                    rem_from_floor[m] = max(
                        0, rem_from_floor[m] - int(math.floor(float(pq) * add_p))
                    )

        is_fl_feas, score_fl, _ = eval_candidate(res_portions)
        if is_fl_feas and (not is_g_feasible or score_fl < best_score):
            best_score = score_fl
            best_portions = dict(res_portions)

    return {oid: cnt for oid, cnt in best_portions.items() if cnt > 0}


def calculate_compressed_ore_for_minerals(
    *,
    mineral_requirements: dict[int, int],
    refine_rate_percent: Decimal,
    optimization_strategy: str = "cost",
    facility_tax_percent: Decimal = Decimal("0.00"),
    reclaim_byproducts: bool = False,
    mineral_prices: dict[int, Decimal] | None = None,
    yield_percent_by_type: dict[int, Decimal] | None = None,
    reprocessor_fee_percent: Decimal = Decimal("0.00"),
    progress_callback=None,
) -> dict[str, object]:
    """Calculate optimal compressed ore purchases needed to satisfy mineral requirements.

    Uses Linear Programming relaxation and combinatorial branch-search to mathematically
    minimize total ISK expenditure or freight volume (m3).
    """
    # AA Example App
    from indy_hub.models import CompressedOreCache

    def update_progress(message: str):
        """Helper to call progress callback if provided."""
        if progress_callback:
            progress_callback(message)
        logger.info(message)

    if not mineral_requirements:
        return {
            "compressed_ores": [],
            "total_cost": Decimal("0.00"),
            "ores_cost": Decimal("0.00"),
            "facility_tax": Decimal("0.00"),
            "facility_tax_percent": Decimal("0.00"),
            "reprocessor_fee": Decimal("0.00"),
            "reprocessor_fee_percent": Decimal("0.00"),
            "gross_cost": Decimal("0.00"),
            "excess_minerals": {},
            "excess_minerals_details": [],
            "excess_minerals_value": Decimal("0.00"),
            "net_effective_cost": Decimal("0.00"),
            "logistics": {
                "raw_minerals_volume_m3": 0.0,
                "compressed_ore_volume_m3": 0.0,
                "volume_saved_m3": 0.0,
                "volume_reduction_percent": 0.0,
            },
            "optimization_strategy": optimization_strategy,
            "prices_estimated": False,
            "provenance": {
                "price_source": "fuzzwork_cache",
                "prices_stale": False,
                "refresh_queued": False,
                "oldest_price_at": None,
                "ores_considered": 0,
                "low_market_ores_excluded": 0,
            },
            "error": None,
        }

    if CompressedOreCache.needs_initial_setup():
        return {
            "compressed_ores": [],
            "total_cost": Decimal("0.00"),
            "ores_cost": Decimal("0.00"),
            "facility_tax": Decimal("0.00"),
            "facility_tax_percent": Decimal("0.00"),
            "reprocessor_fee": Decimal("0.00"),
            "reprocessor_fee_percent": Decimal("0.00"),
            "gross_cost": Decimal("0.00"),
            "excess_minerals": {},
            "excess_minerals_details": [],
            "excess_minerals_value": Decimal("0.00"),
            "net_effective_cost": Decimal("0.00"),
            "logistics": {
                "raw_minerals_volume_m3": 0.0,
                "compressed_ore_volume_m3": 0.0,
                "volume_saved_m3": 0.0,
                "volume_reduction_percent": 0.0,
            },
            "optimization_strategy": optimization_strategy,
            "prices_estimated": False,
            "provenance": {
                "price_source": "fuzzwork_cache",
                "prices_stale": False,
                "refresh_queued": False,
                "oldest_price_at": None,
                "ores_considered": 0,
                "low_market_ores_excluded": 0,
            },
            "error": (
                "Compressed ore cache is not initialized or is outdated. "
                f"Run `{COMPRESSED_ORE_CACHE_LOAD_COMMAND}` in your Alliance Auth installation."
            ),
        }

    prices_are_stale = CompressedOreCache.needs_price_update()
    refresh_queued = False
    if prices_are_stale:
        update_progress("Queueing a market price refresh...")
        try:
            # AA Example App
            from indy_hub.tasks.reprocessing import refresh_compressed_ore_prices

            refresh_compressed_ore_prices.delay()
            refresh_queued = True
        except Exception:
            logger.warning(
                "Unable to queue compressed ore price refresh", exc_info=True
            )

    # Load ore data from cache
    update_progress("Running calculation...")
    cached_ores = CompressedOreCache.objects.all().values(
        "ore_type_id", "ore_name", "reprocessing_outputs", "sell_price"
    )

    ore_mineral_yields: dict[int, dict[int, int]] = {}
    price_map: dict[int, dict[str, Decimal]] = {}
    low_market_excluded = 0

    for ore in cached_ores:
        outputs = {int(k): int(v) for k, v in ore["reprocessing_outputs"].items()}
        if not any(mineral_id in mineral_requirements for mineral_id in outputs.keys()):
            continue

        sell_price = _to_decimal(ore.get("sell_price", 0))
        if sell_price <= Decimal("1"):
            low_market_excluded += 1
            continue

        ore_type_id = ore["ore_type_id"]
        ore_mineral_yields[ore_type_id] = outputs
        price_map[ore_type_id] = {"sell": sell_price}

    if not ore_mineral_yields:
        return {
            "compressed_ores": [],
            "total_cost": Decimal("0.00"),
            "ores_cost": Decimal("0.00"),
            "facility_tax": Decimal("0.00"),
            "facility_tax_percent": Decimal("0.00"),
            "reprocessor_fee": Decimal("0.00"),
            "reprocessor_fee_percent": Decimal("0.00"),
            "gross_cost": Decimal("0.00"),
            "excess_minerals": {},
            "excess_minerals_details": [],
            "excess_minerals_value": Decimal("0.00"),
            "net_effective_cost": Decimal("0.00"),
            "logistics": {
                "raw_minerals_volume_m3": 0.0,
                "compressed_ore_volume_m3": 0.0,
                "volume_saved_m3": 0.0,
                "volume_reduction_percent": 0.0,
            },
            "optimization_strategy": optimization_strategy,
            "prices_estimated": False,
            "provenance": {
                "price_source": "fuzzwork_cache",
                "prices_stale": bool(prices_are_stale),
                "refresh_queued": bool(refresh_queued),
                "oldest_price_at": None,
                "ores_considered": 0,
                "low_market_ores_excluded": int(low_market_excluded),
            },
            "error": "No compressed ores with sell prices above 1 ISK were found for the required minerals",
        }

    # Calculate refine rate ratio
    refine_ratio = _to_decimal(refine_rate_percent) / Decimal("100")
    if refine_ratio <= Decimal("0") or refine_ratio > Decimal("1"):
        refine_ratio = Decimal("0.842")

    tax_rate = max(Decimal("0.00"), _to_decimal(facility_tax_percent))

    # Precompute per-portion yields, volumes, and costs
    ore_portion_data: dict[int, dict[str, object]] = {}
    for ore_type_id, mineral_outputs in ore_mineral_yields.items():
        portion_size = max(get_reprocessing_portion_size(ore_type_id), 1)
        ore_prices = price_map.get(ore_type_id, {})
        ore_unit_price = _to_decimal(ore_prices.get("sell", 0))
        if ore_unit_price <= Decimal("1"):
            continue

        ore_unit_vol = get_type_volume(ore_type_id)
        vol_per_portion = ore_unit_vol * float(portion_size)

        if yield_percent_by_type and ore_type_id in yield_percent_by_type:
            ore_rate = _to_decimal(yield_percent_by_type[ore_type_id])
            ore_refine_ratio = ore_rate / Decimal("100")
            if ore_refine_ratio <= Decimal("0") or ore_refine_ratio > Decimal("1"):
                ore_refine_ratio = refine_ratio
        else:
            ore_refine_ratio = refine_ratio

        refined_per_portion: dict[int, Decimal] = {}
        for mineral_id, base_qty in mineral_outputs.items():
            refined_qty = _to_decimal(base_qty) * ore_refine_ratio
            if refined_qty > 0:
                refined_per_portion[mineral_id] = refined_qty

        if refined_per_portion:
            ore_portion_data[ore_type_id] = {
                "portion_size": portion_size,
                "unit_price": ore_unit_price,
                "unit_volume_m3": ore_unit_vol,
                "vol_per_portion": vol_per_portion,
                "cost_per_portion": ore_unit_price * Decimal(portion_size),
                "refined_per_portion": refined_per_portion,
            }

    # Run Exact Mathematical Solver (Dual Simplex LP + Integer Optimization)
    portion_allocations = _solve_optimal_compressed_ore_portions(
        mineral_demands={int(k): int(v) for k, v in mineral_requirements.items()},
        ore_portion_data=ore_portion_data,
        optimization_strategy=optimization_strategy,
        facility_tax_percent=tax_rate,
        reclaim_byproducts=reclaim_byproducts,
        mineral_prices=mineral_prices,
    )

    selected_ores: dict[int, int] = {}
    for ore_type_id, num_portions in portion_allocations.items():
        if num_portions > 0:
            portion_size = int(ore_portion_data[ore_type_id]["portion_size"])
            selected_ores[ore_type_id] = num_portions * portion_size

    # Calculate total minerals produced and excess
    total_minerals_produced: dict[int, int] = {}
    for ore_type_id, ore_qty in selected_ores.items():
        portion_size = int(ore_portion_data[ore_type_id]["portion_size"])
        num_portions = ore_qty // portion_size

        for mineral_id, refined_per_portion in ore_portion_data[ore_type_id][
            "refined_per_portion"
        ].items():
            refined_qty = int(
                (refined_per_portion * Decimal(num_portions)).quantize(
                    Decimal("1"),
                    rounding=ROUND_FLOOR,
                )
            )
            total_minerals_produced[mineral_id] = (
                total_minerals_produced.get(mineral_id, 0) + refined_qty
            )

    excess_minerals: dict[int, int] = {}
    for mineral_id, produced in total_minerals_produced.items():
        required = mineral_requirements.get(mineral_id, 0)
        if produced > required:
            excess_minerals[mineral_id] = produced - required

    # Build result with ore details, volume logistics, and costs
    compressed_ore_list = []
    ores_cost = Decimal("0.00")
    total_ore_vol_m3 = 0.0

    for ore_type_id, ore_qty in selected_ores.items():
        ore_prices = price_map.get(ore_type_id, {})
        ore_unit_price = _to_decimal(ore_prices.get("sell", 0)).quantize(
            Decimal("0.01")
        )
        ore_total_cost = (_to_decimal(ore_qty) * ore_unit_price).quantize(
            Decimal("0.01")
        )
        ores_cost += ore_total_cost

        unit_vol = float(ore_portion_data[ore_type_id]["unit_volume_m3"])
        line_vol = round(unit_vol * ore_qty, 2)
        total_ore_vol_m3 += line_vol

        ore_refine_rate = float(
            yield_percent_by_type[ore_type_id]
            if (yield_percent_by_type and ore_type_id in yield_percent_by_type)
            else refine_rate_percent
        )

        compressed_ore_list.append(
            {
                "type_id": ore_type_id,
                "type_name": get_type_name(ore_type_id),
                "quantity": ore_qty,
                "portion_size": int(ore_portion_data[ore_type_id]["portion_size"]),
                "portions": ore_qty
                // int(ore_portion_data[ore_type_id]["portion_size"]),
                "refine_rate_percent": ore_refine_rate,
                "unit_price": ore_unit_price,
                "total_cost": ore_total_cost,
                "unit_volume_m3": unit_vol,
                "total_volume_m3": line_vol,
                "mineral_yields": ore_mineral_yields[ore_type_id],
            }
        )

    # Sort by type name for consistent ordering
    compressed_ore_list.sort(key=lambda x: x["type_name"])

    # Facility tax calculation
    facility_tax = (ores_cost * (tax_rate / Decimal("100"))).quantize(Decimal("0.01"))
    rep_fee_rate = max(Decimal("0.00"), _to_decimal(reprocessor_fee_percent))
    reprocessor_fee = (ores_cost * (rep_fee_rate / Decimal("100"))).quantize(
        Decimal("0.01")
    )
    gross_cost = (ores_cost + facility_tax + reprocessor_fee).quantize(Decimal("0.01"))

    # Excess mineral valuation
    excess_minerals_details = []
    excess_minerals_value = Decimal("0.00")
    for min_id, ex_qty in excess_minerals.items():
        min_price = _to_decimal((mineral_prices or {}).get(min_id, 0))
        ex_val = (_to_decimal(ex_qty) * min_price).quantize(Decimal("0.01"))
        excess_minerals_value += ex_val
        excess_minerals_details.append(
            {
                "type_id": min_id,
                "type_name": get_type_name(min_id),
                "quantity": ex_qty,
                "unit_price": min_price,
                "total_value": ex_val,
            }
        )
    excess_minerals_details.sort(key=lambda x: x["type_name"])

    net_effective_cost = max(
        Decimal("0.00"), gross_cost - excess_minerals_value
    ).quantize(Decimal("0.01"))

    # Logistics Volume Calculations
    raw_minerals_vol_m3 = round(
        sum(qty * get_type_volume(mid) for mid, qty in mineral_requirements.items()), 2
    )
    compressed_ore_vol_m3 = round(total_ore_vol_m3, 2)
    volume_saved_m3 = round(max(0.0, raw_minerals_vol_m3 - compressed_ore_vol_m3), 2)
    volume_reduction_percent = (
        round((volume_saved_m3 / raw_minerals_vol_m3) * 100.0, 1)
        if raw_minerals_vol_m3 > 0
        else 0.0
    )

    price_ages = list(
        CompressedOreCache.objects.filter(
            ore_type_id__in=[int(ore["type_id"]) for ore in compressed_ore_list]
        ).values_list("pricing_data_updated", flat=True)
    )
    oldest_price_at = min((value for value in price_ages if value), default=None)

    return {
        "compressed_ores": compressed_ore_list,
        "total_cost": ores_cost.quantize(Decimal("0.01")),
        "ores_cost": ores_cost.quantize(Decimal("0.01")),
        "facility_tax": facility_tax,
        "facility_tax_percent": tax_rate,
        "reprocessor_fee": reprocessor_fee,
        "reprocessor_fee_percent": rep_fee_rate,
        "gross_cost": gross_cost,
        "excess_minerals": excess_minerals,
        "excess_minerals_details": excess_minerals_details,
        "excess_minerals_value": excess_minerals_value,
        "net_effective_cost": net_effective_cost,
        "logistics": {
            "raw_minerals_volume_m3": raw_minerals_vol_m3,
            "compressed_ore_volume_m3": compressed_ore_vol_m3,
            "volume_saved_m3": volume_saved_m3,
            "volume_reduction_percent": volume_reduction_percent,
        },
        "optimization_strategy": optimization_strategy,
        "prices_estimated": bool(prices_are_stale),
        "provenance": {
            "price_source": "fuzzwork_cache",
            "prices_stale": bool(prices_are_stale),
            "refresh_queued": bool(refresh_queued),
            "oldest_price_at": (
                oldest_price_at.isoformat() if oldest_price_at else None
            ),
            "ores_considered": len(ore_mineral_yields),
            "low_market_ores_excluded": int(low_market_excluded),
        },
        "error": None,
    }
