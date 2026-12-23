"""Shared HTTP helpers for non-ESI services."""

from __future__ import annotations

# AA Example App
from indy_hub import __app_name_ua__, __url__, __version__

# ESI traffic is identified by django-esi's provider; every other outbound
# request (SDE, Fuzzwork, EVE Ref, zKillboard) identifies the app with this.
USER_AGENT = f"{__app_name_ua__}/{__version__} (+{__url__})"
