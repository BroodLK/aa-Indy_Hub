# Standard Library
from types import SimpleNamespace
from unittest.mock import MagicMock, PropertyMock, patch

# Third Party
from celery import shared_task
from celery.exceptions import Retry

# Django
from django.test import SimpleTestCase

# Alliance Auth
from esi.decorators import rate_limit_retry_task
from esi.exceptions import ESIErrorLimitException, HTTPNotModified

# AA Example App
from indy_hub.services.esi_client import ESIClient, ESIRateLimitError


class ESIClientPaginationTest(SimpleTestCase):
    def test_fetch_paginated_propagates_force_refresh_to_results(self):
        client = ESIClient.__new__(ESIClient)
        client._get_token = MagicMock(return_value=MagicMock())
        result_obj = MagicMock()
        result_obj.results.return_value = [{"contract_id": 1}]
        operation_fn = MagicMock(return_value=result_obj)
        client._resolve_operation = MagicMock(return_value=operation_fn)
        client._coerce_mapping = MagicMock(side_effect=lambda item: item)

        payload = client._fetch_paginated(
            character_id=123,
            scope="esi-contracts.read_corporation_contracts.v1",
            endpoint="/corporations/123/contracts/",
            resource="Contracts",
            operation="get_corporations_corporation_id_contracts",
            params={"corporation_id": 123},
            force_refresh=True,
        )

        self.assertEqual(payload, [{"contract_id": 1}])
        result_obj.results.assert_called_once_with(force_refresh=True)

    def test_fetch_paginated_returns_data_without_etag_after_304(self):
        client = ESIClient.__new__(ESIClient)
        token_obj = MagicMock()
        client._get_token = MagicMock(return_value=token_obj)

        first_result = MagicMock()
        first_result.results.side_effect = HTTPNotModified(status_code=304, headers={})

        second_result = MagicMock()
        second_result.results.return_value = [{"contract_id": 7}]

        operation_fn = MagicMock(side_effect=[first_result, second_result])
        client._resolve_operation = MagicMock(return_value=operation_fn)
        client._coerce_mapping = MagicMock(side_effect=lambda item: item)

        payload = client._fetch_paginated(
            character_id=123,
            scope="esi-contracts.read_character_contracts.v1",
            endpoint="/characters/123/contracts/",
            resource="Contracts",
            operation="get_characters_character_id_contracts",
            params={"character_id": 123},
            force_refresh=False,
        )

        self.assertEqual(payload, [{"contract_id": 7}])
        second_result.results.assert_called_once_with(use_etag=False)


class ESIClientAuthedCallTest(SimpleTestCase):
    def test_call_authed_returns_data_without_etag_after_304(self):
        client = ESIClient.__new__(ESIClient)
        token_obj = MagicMock()

        first_result = MagicMock()
        first_result.results.side_effect = HTTPNotModified(status_code=304, headers={})

        second_result = MagicMock()
        second_result.results.return_value = {"ok": True}

        operation = MagicMock(side_effect=[first_result, second_result])

        payload = client._call_authed(
            token_obj,
            character_id=123,
            endpoint="/characters/123/contracts/",
            scope="esi-contracts.read_character_contracts.v1",
            operation=operation,
        )

        self.assertEqual(payload, {"ok": True})
        second_result.results.assert_called_once_with(use_etag=False)


class _Model:
    """Mimics django-esi response models: attribute access, no ``in`` support."""

    def __init__(self, **data):
        self._data = data

    def __iter__(self):
        return iter(self._data.items())

    def model_dump(self):
        return dict(self._data)


def _operation(payload=None, *, error=None):
    result = MagicMock()
    result.results.return_value = payload
    result.results.side_effect = error
    return MagicMock(return_value=result)


@shared_task(bind=True, name="indy_hub.tests.rate_limited")
@rate_limit_retry_task
def _rate_limited_task(self):
    raise ESIRateLimitError(retry_after=17)


class ESIClientPayloadTest(SimpleTestCase):
    """Payloads are lists of response models, even for single-object routes."""

    def _client(self, **resources):
        patcher = patch.object(ESIClient, "client", new_callable=PropertyMock)
        patcher.start().return_value = SimpleNamespace(**resources)
        self.addCleanup(patcher.stop)
        client = ESIClient()
        client._get_token = MagicMock(return_value=MagicMock())
        return client

    def test_names_are_read_from_models_and_skip_structure_ids(self):
        operation = _operation([_Model(id=60003760, name="Jita 4-4")])
        client = self._client(Universe=SimpleNamespace(PostUniverseNames=operation))

        names = client.resolve_ids_to_names([60003760, 60003760, 1036732971380])

        self.assertEqual(names, {60003760: "Jita 4-4"})
        operation.assert_called_once_with(body=[60003760])

    def test_affiliation_lookup_is_one_bulk_request(self):
        operation = _operation(
            [
                _Model(character_id=1, corporation_id=10),
                _Model(character_id=2, corporation_id=20),
            ]
        )
        client = self._client(
            Character=SimpleNamespace(PostCharactersAffiliation=operation)
        )

        self.assertEqual(
            client.fetch_character_corporation_ids([2, 1, 2]), {1: 10, 2: 20}
        )
        operation.assert_called_once_with(body=[1, 2])

    def test_skill_levels_are_unwrapped_from_result_list(self):
        operation = _operation(
            [
                _Model(
                    skills=[
                        {
                            "skill_id": 3387,
                            "active_skill_level": 4,
                            "trained_skill_level": 5,
                        }
                    ]
                )
            ]
        )
        client = self._client(
            Skills=SimpleNamespace(GetCharactersCharacterIdSkills=operation)
        )

        self.assertEqual(
            client.fetch_character_skill_levels(1),
            {3387: {"active": 4, "trained": 5}},
        )

    def test_structure_lookup_propagates_rate_limit(self):
        operation = _operation(error=ESIErrorLimitException(reset=30))
        client = self._client(
            Universe=SimpleNamespace(GetUniverseStructuresStructureId=operation)
        )

        with self.assertRaises(ESIRateLimitError) as caught:
            client.fetch_structure_name(1036732971380, 1)
        self.assertEqual(caught.exception.retry_after, 30)

    def test_rate_limit_error_triggers_django_esi_task_retry(self):
        with patch.object(
            _rate_limited_task, "retry", side_effect=Retry()
        ) as mock_retry:
            with self.assertRaises(Retry):
                _rate_limited_task()
        mock_retry.assert_called_once_with(countdown=17)
