"""Shared service providers for indy_hub."""

# Alliance Auth
from esi.openapi_clients import ESIClientProvider

# AA Example App
# Local
from indy_hub import __app_name_ua__, __url__, __version__
from indy_hub.app_settings import ESI_COMPATIBILITY_DATE

# Every ESI operation the app calls. The spec is filtered down to this list, so
# an operation missing here raises AttributeError when it is resolved.
ESI_OPERATIONS = [
    "GetCharactersCharacterIdAssets",
    "GetCharactersCharacterIdBlueprints",
    "GetCharactersCharacterIdContracts",
    "GetCharactersCharacterIdContractsContractIdItems",
    "GetCharactersCharacterIdIndustryJobs",
    "GetCharactersCharacterIdOnline",
    "GetCharactersCharacterIdRoles",
    "GetCharactersCharacterIdSkills",
    "GetContractsPublicItemsContractId",
    "GetContractsPublicRegionId",
    "GetCorporationsCorporationIdAssets",
    "GetCorporationsCorporationIdBlueprints",
    "GetCorporationsCorporationIdContracts",
    "GetCorporationsCorporationIdContractsContractIdItems",
    "GetCorporationsCorporationIdDivisions",
    "GetCorporationsCorporationIdIndustryJobs",
    "GetCorporationsCorporationIdOrders",
    "GetCorporationsCorporationIdStructures",
    "GetCorporationsCorporationIdWalletsDivisionJournal",
    "GetCorporationsCorporationIdWalletsDivisionTransactions",
    "GetIndustryFacilities",
    "GetIndustrySystems",
    "GetUniverseStructuresStructureId",
    "PostCharactersAffiliation",
    "PostCharactersCharacterIdAssetsNames",
    "PostCorporationsCorporationIdAssetsNames",
    "PostUniverseNames",
]

esi_provider = ESIClientProvider(
    compatibility_date=ESI_COMPATIBILITY_DATE,
    ua_appname=__app_name_ua__,
    ua_version=__version__,
    ua_url=__url__,
    operations=ESI_OPERATIONS,
)
