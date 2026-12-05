"""Tests for public contract scanner hull counting and fit labels."""

# Standard Library
from unittest.mock import patch

# Django
from django.core.cache import cache
from django.test import TestCase

# AA Example App
from indy_hub.services import public_contract_scanner as scanner

STORMBRINGER = 87381
MODULE = 2048
TARGET_STRUCTURE = 1051373639126  # 9WVY-F


class FitLabelTests(TestCase):
    def test_full_fit_requires_five_items_per_hull(self):
        self.assertEqual(scanner._fit_label(15, 75), "Likely Fit")
        self.assertEqual(scanner._fit_label(15, 200), "Likely Fit")

    def test_partial_fit(self):
        self.assertEqual(scanner._fit_label(15, 1), "Likely Partially Fit")
        self.assertEqual(scanner._fit_label(15, 74), "Likely Partially Fit")
        self.assertEqual(scanner._fit_label(1, 4), "Likely Partially Fit")

    def test_unfit_when_no_items(self):
        self.assertEqual(scanner._fit_label(15, 0), "Unfit")
        self.assertEqual(scanner._fit_label(1, 0), "Unfit")

    def test_single_hull(self):
        self.assertEqual(scanner._fit_label(1, 5), "Likely Fit")


class ShipLabelTests(TestCase):
    def test_single_hull(self):
        counts = {"Stormbringer": 1}
        self.assertEqual(scanner._ship_label(counts, "Stormbringer"), "Stormbringer")
        self.assertEqual(scanner._ship_contents(counts, "Stormbringer"), [])

    def test_multiple_of_same_hull(self):
        counts = {"Stormbringer": 15}
        self.assertEqual(
            scanner._ship_label(counts, "Stormbringer"), "Stormbringer (x15)"
        )
        self.assertEqual(scanner._ship_contents(counts, "Stormbringer"), [])

    def test_mixed_hulls(self):
        counts = {"Hound": 1, "Drake": 1, "Exequror": 2, "Moa": 1}
        primary = scanner._primary_ship(counts, [])
        self.assertEqual(primary, "Exequror")
        self.assertEqual(
            scanner._ship_label(counts, primary), "Exequror +3 more (5 hulls)"
        )
        self.assertEqual(
            scanner._ship_contents(counts, primary),
            ["Exequror (x2)", "Hound", "Drake", "Moa"],
        )

    def test_primary_tie_keeps_first_seen(self):
        counts = {"Drake": 1, "Hound": 1}
        self.assertEqual(scanner._primary_ship(counts, []), "Drake")

    def test_capital_is_primary(self):
        counts = {"Drake": 3, "Thanatos": 1}
        primary = scanner._primary_ship(counts, ["Thanatos"])
        self.assertEqual(primary, "Thanatos")
        self.assertEqual(
            scanner._ship_label(counts, primary), "Thanatos +3 more (4 hulls)"
        )


class ScanPublicContractsTests(TestCase):
    def setUp(self):
        cache.clear()

    def _run_scan(self, items):
        contracts = [
            {
                "contract_id": 1,
                "type": "item_exchange",
                "price": 27_060_000_000,
                "start_location_id": TARGET_STRUCTURE,
                "end_location_id": TARGET_STRUCTURE,
            }
        ]
        types = {
            STORMBRINGER: {"name": "Stormbringer", "group_id": 419},
            MODULE: {"name": "Damage Control II", "group_id": 60},
        }
        groups = {419: {"category_id": 6}, 60: {"category_id": 7}}

        def fake_run(operation, **kwargs):
            if operation == "get_contracts_public_region_id":
                if kwargs["region_id"] == 10000066 and kwargs["page"] == 1:
                    return contracts
                return []
            if operation == "get_contracts_public_items_contract_id":
                return items
            if operation == "get_universe_structures_structure_id":
                return {"solar_system_id": 30005137}
            if operation == "get_universe_types_type_id":
                return types[kwargs["type_id"]]
            if operation == "get_universe_groups_group_id":
                return groups[kwargs["group_id"]]
            raise AssertionError(f"unexpected operation {operation}")

        with (
            patch.object(
                scanner, "_resolve_operation", side_effect=lambda _tag, op: op
            ),
            patch.object(
                scanner,
                "_run_openapi_operation",
                side_effect=lambda op, prefer_disable_etag=True, **kw: fake_run(
                    op, **kw
                ),
            ),
            patch.object(scanner.apps, "is_installed", return_value=False),
        ):
            return scanner.scan_public_contracts(max_pages=2)

    def test_fifteen_fitted_stormbringers(self):
        items = [{"type_id": STORMBRINGER, "quantity": 1} for _ in range(15)]
        items += [{"type_id": MODULE, "quantity": 1} for _ in range(75)]
        result = self._run_scan(items)
        self.assertIn(
            "- **NEW** Stormbringer (x15) - 27.06bil - 9WVY-F - Likely Fit",
            result["results"],
        )
        self.assertEqual(result["diagnostics"]["ship_hulls"], 15)

    def test_packaged_stack_without_items_is_unfit(self):
        items = [{"type_id": STORMBRINGER, "quantity": 15}]
        result = self._run_scan(items)
        self.assertIn(
            "- **NEW** Stormbringer (x15) - 27.06bil - 9WVY-F - Unfit",
            result["results"],
        )

    def test_partially_fit(self):
        items = [{"type_id": STORMBRINGER, "quantity": 1} for _ in range(15)]
        items += [{"type_id": MODULE, "quantity": 1} for _ in range(10)]
        result = self._run_scan(items)
        self.assertIn(
            "- **NEW** Stormbringer (x15) - 27.06bil - 9WVY-F - Likely Partially Fit",
            result["results"],
        )
