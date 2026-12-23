"""Helpers to load industry data from the EVE SDE into indy_hub tables."""

from __future__ import annotations

# Standard Library
import csv
import json
import logging
import tempfile
from collections.abc import Iterable
from pathlib import Path

# Third Party
import requests

# Django
from django.db import transaction

# Alliance Auth (External Libs)
from eve_sde.models import ItemType
from eve_sde.sde_tasks import SDE_FOLDER as DEFAULT_SDE_FOLDER

# AA Example App
from indy_hub.models import (
    SdeIndustryActivityMaterial,
    SdeIndustryActivityProduct,
    SdeMarketGroup,
)
from indy_hub.services.sde_lookup import download_sde_tables

logger = logging.getLogger(__name__)


class SdeIndustryLoadError(RuntimeError):
    """Raised when SDE industry data could not be loaded."""


def _as_int(value, default: int | None = None) -> int | None:
    if value is None or value == "":
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _iter_jsonl_rows(file_path: Path):
    with file_path.open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                continue


def _as_activity_ids(activity_name: str | None) -> list[int]:
    if not activity_name:
        return []
    normalized = str(activity_name).strip().lower()
    mapping = {
        "manufacturing": [1],
        "research_time": [3],
        "research_material": [4],
        "copying": [5],
        "invention": [8],
        "reaction": [9, 11],
        "reactions": [9, 11],
    }
    return mapping.get(normalized, [])


def _bulk_flush(model_cls, buffer: list, *, batch_size: int) -> None:
    if not buffer:
        return
    model_cls.objects.bulk_create(buffer, batch_size=batch_size)
    buffer.clear()


def _load_market_groups_from_jsonl(
    file_path: Path,
    *,
    batch_size: int,
    cleanup: bool,
) -> int:
    if cleanup:
        SdeMarketGroup.objects.all().delete()

    created = 0
    buffer: list[SdeMarketGroup] = []
    parent_updates: list[tuple[int, int]] = []
    group_ids: set[int] = set()
    for row in _iter_jsonl_rows(file_path):
        group_id = _as_int(row.get("marketGroupID") or row.get("_key"))
        if not group_id:
            continue
        name = (row.get("name") or {}).get("en") or ""
        parent_id = _as_int(row.get("parentGroupID"))
        group_ids.add(group_id)
        buffer.append(
            SdeMarketGroup(
                id=group_id,
                name=name,
            )
        )
        if parent_id:
            parent_updates.append((group_id, parent_id))
        created += 1
        if len(buffer) >= batch_size:
            _bulk_flush(SdeMarketGroup, buffer, batch_size=batch_size)

    _bulk_flush(SdeMarketGroup, buffer, batch_size=batch_size)

    if parent_updates:
        update_buffer: list[SdeMarketGroup] = []
        for group_id, parent_id in parent_updates:
            if parent_id not in group_ids:
                continue
            update_buffer.append(SdeMarketGroup(id=group_id, parent_id=parent_id))
            if len(update_buffer) >= batch_size:
                SdeMarketGroup.objects.bulk_update(
                    update_buffer, ["parent_id"], batch_size=batch_size
                )
                update_buffer.clear()

        if update_buffer:
            SdeMarketGroup.objects.bulk_update(
                update_buffer, ["parent_id"], batch_size=batch_size
            )
    return created


def _load_industry_products_from_jsonl(
    file_path: Path,
    *,
    batch_size: int,
    cleanup: bool,
) -> int:
    if cleanup:
        SdeIndustryActivityProduct.objects.all().delete()

    existing_types = set(ItemType.objects.values_list("id", flat=True))
    created = 0
    skipped = 0
    buffer: list[SdeIndustryActivityProduct] = []

    for row in _iter_jsonl_rows(file_path):
        eve_type_id = _as_int(row.get("typeID"))
        product_type_id = _as_int(row.get("productTypeID"))
        if not eve_type_id or not product_type_id:
            continue
        if eve_type_id not in existing_types or product_type_id not in existing_types:
            skipped += 1
            continue
        activity_id = _as_int(row.get("activityID"), 0) or 0
        quantity = _as_int(row.get("quantity"), 0) or 0
        buffer.append(
            SdeIndustryActivityProduct(
                eve_type_id=eve_type_id,
                activity_id=activity_id,
                product_eve_type_id=product_type_id,
                quantity=quantity,
            )
        )
        created += 1
        if len(buffer) >= batch_size:
            _bulk_flush(SdeIndustryActivityProduct, buffer, batch_size=batch_size)

    _bulk_flush(SdeIndustryActivityProduct, buffer, batch_size=batch_size)
    if skipped:
        logger.warning(
            "Skipped %s product rows due to missing ItemType entries", skipped
        )
    return created


def _load_industry_materials_from_jsonl(
    file_path: Path,
    *,
    batch_size: int,
    cleanup: bool,
) -> int:
    if cleanup:
        SdeIndustryActivityMaterial.objects.all().delete()

    existing_types = set(ItemType.objects.values_list("id", flat=True))
    created = 0
    skipped = 0
    buffer: list[SdeIndustryActivityMaterial] = []

    for row in _iter_jsonl_rows(file_path):
        eve_type_id = _as_int(row.get("typeID"))
        material_type_id = _as_int(row.get("materialTypeID"))
        if not eve_type_id or not material_type_id:
            continue
        if eve_type_id not in existing_types or material_type_id not in existing_types:
            skipped += 1
            continue
        activity_id = _as_int(row.get("activityID"), 0) or 0
        quantity = _as_int(row.get("quantity"), 0) or 0
        buffer.append(
            SdeIndustryActivityMaterial(
                eve_type_id=eve_type_id,
                activity_id=activity_id,
                material_eve_type_id=material_type_id,
                quantity=quantity,
            )
        )
        created += 1
        if len(buffer) >= batch_size:
            _bulk_flush(SdeIndustryActivityMaterial, buffer, batch_size=batch_size)

    _bulk_flush(SdeIndustryActivityMaterial, buffer, batch_size=batch_size)
    if skipped:
        logger.warning(
            "Skipped %s material rows due to missing ItemType entries", skipped
        )
    return created


def _load_industry_from_blueprints_jsonl(
    file_path: Path,
    *,
    batch_size: int,
    cleanup: bool,
) -> dict[str, int]:
    if cleanup:
        SdeIndustryActivityProduct.objects.all().delete()
        SdeIndustryActivityMaterial.objects.all().delete()

    existing_types = set(ItemType.objects.values_list("id", flat=True))
    created_products = 0
    created_materials = 0
    skipped_products = 0
    skipped_materials = 0
    product_buffer: list[SdeIndustryActivityProduct] = []
    material_buffer: list[SdeIndustryActivityMaterial] = []

    def _flush_products() -> None:
        if product_buffer:
            _bulk_flush(
                SdeIndustryActivityProduct, product_buffer, batch_size=batch_size
            )

    def _flush_materials() -> None:
        if material_buffer:
            _bulk_flush(
                SdeIndustryActivityMaterial, material_buffer, batch_size=batch_size
            )

    for row in _iter_jsonl_rows(file_path):
        eve_type_id = _as_int(row.get("_key")) or _as_int(
            row.get("typeID") or row.get("blueprintTypeID")
        )
        if not eve_type_id:
            continue
        if eve_type_id not in existing_types:
            continue

        activities = row.get("activities") or {}
        if not isinstance(activities, dict):
            continue

        for activity_name, activity_data in activities.items():
            activity_ids = _as_activity_ids(activity_name)
            if not activity_ids:
                continue
            if not isinstance(activity_data, dict):
                continue

            products: Iterable[dict] = activity_data.get("products") or []
            materials: Iterable[dict] = activity_data.get("materials") or []

            for product in products:
                if not isinstance(product, dict):
                    continue
                product_type_id = _as_int(
                    product.get("typeID") or product.get("productTypeID")
                )
                if not product_type_id:
                    continue
                if product_type_id not in existing_types:
                    skipped_products += 1
                    continue
                quantity = _as_int(product.get("quantity"), 0) or 0
                for activity_id in activity_ids:
                    product_buffer.append(
                        SdeIndustryActivityProduct(
                            eve_type_id=eve_type_id,
                            activity_id=activity_id,
                            product_eve_type_id=product_type_id,
                            quantity=quantity,
                        )
                    )
                    created_products += 1
                    if len(product_buffer) >= batch_size:
                        _flush_products()

            for material in materials:
                if not isinstance(material, dict):
                    continue
                material_type_id = _as_int(
                    material.get("typeID") or material.get("materialTypeID")
                )
                if not material_type_id:
                    continue
                if material_type_id not in existing_types:
                    skipped_materials += 1
                    continue
                quantity = _as_int(material.get("quantity"), 0) or 0
                for activity_id in activity_ids:
                    material_buffer.append(
                        SdeIndustryActivityMaterial(
                            eve_type_id=eve_type_id,
                            activity_id=activity_id,
                            material_eve_type_id=material_type_id,
                            quantity=quantity,
                        )
                    )
                    created_materials += 1
                    if len(material_buffer) >= batch_size:
                        _flush_materials()

    _flush_products()
    _flush_materials()

    if skipped_products:
        logger.warning(
            "Skipped %s product rows due to missing ItemType entries",
            skipped_products,
        )
    if skipped_materials:
        logger.warning(
            "Skipped %s material rows due to missing ItemType entries",
            skipped_materials,
        )

    return {
        "industry_products": created_products,
        "industry_materials": created_materials,
    }


def _load_industry_products_from_csv(
    file_path: Path,
    *,
    batch_size: int,
    cleanup: bool,
) -> int:
    if cleanup:
        SdeIndustryActivityProduct.objects.all().delete()

    existing_types = set(ItemType.objects.values_list("id", flat=True))
    created = 0
    skipped = 0
    buffer: list[SdeIndustryActivityProduct] = []

    with file_path.open("r", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            eve_type_id = _as_int(row.get("typeID"))
            product_type_id = _as_int(row.get("productTypeID"))
            if not eve_type_id or not product_type_id:
                continue
            if (
                eve_type_id not in existing_types
                or product_type_id not in existing_types
            ):
                skipped += 1
                continue
            activity_id = _as_int(row.get("activityID"), 0) or 0
            quantity = _as_int(row.get("quantity"), 0) or 0
            buffer.append(
                SdeIndustryActivityProduct(
                    eve_type_id=eve_type_id,
                    activity_id=activity_id,
                    product_eve_type_id=product_type_id,
                    quantity=quantity,
                )
            )
            created += 1
            if len(buffer) >= batch_size:
                _bulk_flush(SdeIndustryActivityProduct, buffer, batch_size=batch_size)

    _bulk_flush(SdeIndustryActivityProduct, buffer, batch_size=batch_size)
    if skipped:
        logger.warning(
            "Skipped %s product rows due to missing ItemType entries", skipped
        )
    return created


def load_industry_sde(
    *,
    sde_folder: str | None = None,
    download: bool = True,
    cleanup: bool = True,
    batch_size: int = 5000,
    keep_sde_folder: bool = False,
    load_market_groups: bool = True,
) -> dict[str, int]:
    """Load industry activity data (products/materials + market groups) from the SDE."""

    if not ItemType.objects.exists():
        raise SdeIndustryLoadError(
            "ItemType table is empty. Run `python manage.py esde_load_sde` first."
        )

    folder = Path(sde_folder or DEFAULT_SDE_FOLDER)
    options = {
        "cleanup": cleanup,
        "batch_size": batch_size,
        "load_market_groups": load_market_groups,
    }

    if not download:
        return _import_industry_tables(folder, **options)
    if keep_sde_folder:
        _download_industry_tables(folder, load_market_groups=load_market_groups)
        return _import_industry_tables(folder, **options)
    with tempfile.TemporaryDirectory(prefix="indy_hub_sde_") as temp_folder:
        folder = Path(temp_folder)
        _download_industry_tables(folder, load_market_groups=load_market_groups)
        return _import_industry_tables(folder, **options)


def _download_industry_tables(folder: Path, *, load_market_groups: bool) -> None:
    """Fetch only the tables this import needs, not the full SDE archive."""
    tables = ["blueprints"]
    if load_market_groups:
        tables.append("marketGroups")
    try:
        release = download_sde_tables(tables, folder)
    except (requests.RequestException, KeyError, ValueError) as exc:
        raise SdeIndustryLoadError(f"SDE download failed: {exc}") from exc
    logger.info("Downloaded SDE release %s (%s)", release, ", ".join(tables))


@transaction.atomic
def _import_industry_tables(
    folder: Path,
    *,
    cleanup: bool,
    batch_size: int,
    load_market_groups: bool,
) -> dict[str, int]:
    """Import SDE JSON Lines files; the old rows survive if anything fails."""
    results: dict[str, int] = {}

    market_groups_file = folder / "marketGroups.jsonl"
    if load_market_groups and market_groups_file.exists():
        results["market_groups"] = _load_market_groups_from_jsonl(
            market_groups_file,
            batch_size=batch_size,
            cleanup=cleanup,
        )
    elif load_market_groups:
        logger.warning("marketGroups.jsonl not found; skipping market group import.")

    products_file = folder / "industryActivityProducts.jsonl"
    used_blueprints = False
    if products_file.exists():
        results["industry_products"] = _load_industry_products_from_jsonl(
            products_file,
            batch_size=batch_size,
            cleanup=cleanup,
        )
    else:
        blueprints_file = folder / "blueprints.jsonl"
        if blueprints_file.exists():
            results.update(
                _load_industry_from_blueprints_jsonl(
                    blueprints_file,
                    batch_size=batch_size,
                    cleanup=cleanup,
                )
            )
            used_blueprints = True
        else:
            csv_fallback = Path("data") / "sde" / "industryActivityProducts.csv"
            if csv_fallback.exists():
                logger.warning(
                    "industryActivityProducts.jsonl not found, using %s fallback.",
                    csv_fallback,
                )
                results["industry_products"] = _load_industry_products_from_csv(
                    csv_fallback,
                    batch_size=batch_size,
                    cleanup=cleanup,
                )
            else:
                raise SdeIndustryLoadError(
                    "industryActivityProducts.jsonl not found and no CSV fallback present."
                )

    materials_file = folder / "industryActivityMaterials.jsonl"
    if materials_file.exists():
        results["industry_materials"] = _load_industry_materials_from_jsonl(
            materials_file,
            batch_size=batch_size,
            cleanup=cleanup,
        )
    elif not used_blueprints:
        logger.warning(
            "industryActivityMaterials.jsonl not found; material requirements will be missing."
        )

    return results
