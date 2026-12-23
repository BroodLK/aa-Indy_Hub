"""Static data must come from the SDE, and ESI data must survive ESI failures."""

# Standard Library
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, patch

# Django
from django.core.cache import cache
from django.test import TestCase
from django.utils import timezone

# Alliance Auth (External Libs)
from eve_sde.models import ItemCategory, ItemGroup, ItemType, NPCStation, SolarSystem

# AA Example App
from indy_hub import sde_loader
from indy_hub.models import (
    CachedCorporationDivision,
    CachedStructureName,
    PublicJitaContract,
    PublicJitaContractItem,
    SdeIndustryActivityProduct,
    SdeMarketGroup,
)
from indy_hub.services import (
    asset_cache,
    public_contracts,
    public_contracts_store,
    sde_lookup,
)
from indy_hub.services.esi_client import ESIClientError, ESIRateLimitError
from indy_hub.utils import eve as eve_utils

STATION_ID = 60012345
STRUCTURE_ID = 1036732971380


def _response(payload, status_code=200):
    response = MagicMock(status_code=status_code)
    response.json.return_value = payload
    return response


class SdeLookupTests(TestCase):
    def setUp(self):
        cache.clear()
        sde_lookup._STATION_SYSTEM_IDS.clear()

    @patch("indy_hub.services.sde_lookup.requests.get")
    def test_local_sde_is_used_without_any_request(self, mock_get):
        category = ItemCategory.objects.create(id=6, name="Ship")
        group = ItemGroup.objects.create(id=25, name="Frigate", category=category)
        ItemType.objects.create(id=587, name="Rifter", group=group)

        self.assertEqual(
            sde_lookup.get_type_info([587]),
            {587: {"name": "Rifter", "group_id": 25, "category_id": 6}},
        )
        mock_get.assert_not_called()

    @patch("indy_hub.services.sde_lookup.requests.get")
    def test_types_newer_than_local_sde_come_from_rest_api(self, mock_get):
        records = {
            "types/999999.json": {"name": {"en": "New Hull"}, "groupID": 25},
            "groups/25.json": {"categoryID": 6},
        }
        mock_get.side_effect = lambda url, **_kw: _response(
            records[url.split("/latest/")[1]]
        )

        expected = {999999: {"name": "New Hull", "group_id": 25, "category_id": 6}}
        self.assertEqual(sde_lookup.get_type_info([999999]), expected)
        self.assertEqual(sde_lookup.get_type_info([999999]), expected)
        self.assertEqual(mock_get.call_count, 2)

    def test_jita_check_uses_station_system(self):
        system = SolarSystem.objects.create(
            id=public_contracts.JITA_SYSTEM_ID, name="Jita"
        )
        NPCStation.objects.create(id=STATION_ID, name="A", solar_system=system)

        self.assertTrue(public_contracts._is_jita_location_id(STATION_ID))
        self.assertFalse(public_contracts._is_jita_location_id(STRUCTURE_ID))


class LocationNameTests(TestCase):
    def setUp(self):
        eve_utils._LOCATION_NAME_CACHE.clear()
        eve_utils._STRUCTURE_LOOKUP_PAUSE_UNTIL = 0.0
        self.addCleanup(eve_utils._LOCATION_NAME_CACHE.clear)
        self.addCleanup(setattr, eve_utils, "_STRUCTURE_LOOKUP_PAUSE_UNTIL", 0.0)

    @patch("indy_hub.utils.eve.shared_client")
    def test_station_name_comes_from_sde(self, mock_client):
        NPCStation.objects.create(id=STATION_ID, name="Some Station")

        self.assertEqual(
            eve_utils.resolve_location_name(STATION_ID, force_refresh=True),
            "Some Station",
        )
        mock_client.resolve_ids_to_names.assert_not_called()

    @patch("indy_hub.utils.eve.time.sleep")
    @patch("indy_hub.utils.eve.shared_client")
    def test_rate_limit_stops_lookups_without_sleeping(self, mock_client, mock_sleep):
        mock_client.fetch_structure_name.side_effect = ESIRateLimitError(retry_after=60)

        for _attempt in range(2):
            name = eve_utils.resolve_location_name(
                STRUCTURE_ID, character_id=1, force_refresh=True
            )
            self.assertEqual(name, f"Structure {STRUCTURE_ID}")

        self.assertEqual(mock_client.fetch_structure_name.call_count, 1)
        self.assertNotIn(STRUCTURE_ID, eve_utils._LOCATION_NAME_CACHE)
        mock_sleep.assert_not_called()

    @patch("indy_hub.services.asset_cache.shared_client")
    def test_stations_never_hit_the_structures_route(self, mock_client):
        NPCStation.objects.create(id=STATION_ID, name="Some Station")
        mock_client.resolve_ids_to_names.return_value = {STATION_ID + 1: "Newer"}

        names = asset_cache.resolve_structure_names(
            [STATION_ID, STATION_ID + 1], character_id=1
        )

        self.assertEqual(names, {STATION_ID: "Some Station", STATION_ID + 1: "Newer"})
        mock_client.fetch_structure_name.assert_not_called()
        mock_client.resolve_ids_to_names.assert_called_once_with([STATION_ID + 1])
        self.assertEqual(CachedStructureName.objects.count(), 2)


class CorporationDivisionTests(TestCase):
    @patch("indy_hub.services.asset_cache._get_character_for_scope", return_value=1)
    def test_failed_refresh_keeps_known_names(self, _mock_character):
        CachedCorporationDivision.objects.create(
            corporation_id=5, division=1, name="Minerals", synced_at=timezone.now()
        )
        with patch.object(
            asset_cache.shared_client,
            "fetch_corporation_divisions",
            side_effect=ESIClientError("boom"),
        ):
            asset_cache._refresh_corp_divisions(5)

        self.assertEqual(CachedCorporationDivision.objects.get().name, "Minerals")


class PublicContractSyncTests(TestCase):
    def setUp(self):
        cache.clear()

    def test_region_is_fetched_with_one_call(self):
        operation = MagicMock()
        operation.return_value.results.return_value = [{"contract_id": 1}]

        rows = public_contracts._fetch_public_contracts_cached(
            get_public_contracts=operation
        )

        self.assertEqual(rows, [{"contract_id": 1}])
        operation.assert_called_once_with(
            region_id=public_contracts.THE_FORGE_REGION_ID
        )

    def test_items_are_fetched_once_and_rate_limit_stops_the_sync(self):
        for contract_id in (1, 2, 3):
            PublicJitaContract.objects.create(contract_id=contract_id)
        PublicJitaContractItem.objects.create(contract_id=1, record_id=1, type_id=34)

        with (
            patch.object(
                public_contracts_store, "_resolve_operation", return_value=MagicMock()
            ),
            patch.object(
                public_contracts_store,
                "_fetch_public_contract_items_cached",
                side_effect=ESIRateLimitError(retry_after=60),
            ) as mock_fetch,
            self.assertRaises(ESIRateLimitError),
        ):
            public_contracts_store._sync_contract_items(contract_ids=[1, 2, 3])

        self.assertEqual(mock_fetch.call_count, 1)
        self.assertEqual(mock_fetch.call_args.kwargs["contract_id"], 2)


class SdeIndustryLoaderTests(TestCase):
    def setUp(self):
        for type_id in (681, 165, 38):
            ItemType.objects.create(id=type_id, name=str(type_id))

    @staticmethod
    def _write(folder, blueprint_key, group_key):
        blueprint = {
            blueprint_key: 681,
            "activities": {
                "manufacturing": {
                    "materials": [{"quantity": 86, "typeID": 38}],
                    "products": [{"quantity": 1, "typeID": 165}],
                }
            },
        }
        group = {group_key: 2, "name": {"en": "Blueprints"}}
        Path(folder, "blueprints.jsonl").write_text(json.dumps(blueprint) + "\n")
        Path(folder, "marketGroups.jsonl").write_text(json.dumps(group) + "\n")

    def test_rest_api_and_zip_key_names_both_load(self):
        for keys in (("blueprintTypeID", "marketGroupID"), ("_key", "_key")):
            with self.subTest(keys=keys), TemporaryDirectory() as folder:
                self._write(folder, *keys)
                sde_loader.load_industry_sde(sde_folder=folder, download=False)
                self.assertEqual(
                    SdeIndustryActivityProduct.objects.get().product_eve_type_id, 165
                )
                self.assertEqual(SdeMarketGroup.objects.get().id, 2)

    def test_download_fetches_only_the_needed_tables(self):
        def fake_download(tables, folder):
            self.assertEqual(list(tables), ["blueprints", "marketGroups"])
            self._write(folder, "blueprintTypeID", "marketGroupID")
            return "20260101T000000Z"

        with patch.object(sde_loader, "download_sde_tables", side_effect=fake_download):
            result = sde_loader.load_industry_sde()

        self.assertEqual(
            result,
            {"market_groups": 1, "industry_products": 1, "industry_materials": 1},
        )
