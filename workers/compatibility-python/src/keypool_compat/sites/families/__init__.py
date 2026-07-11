from __future__ import annotations

from typing import Any, Mapping

from ..contracts import SiteAdapterFailure, SiteFamilyAdapter
from .new_api import NewApiAdapter
from .sevnx import SevnxAdapter
from .tokaify import TokaifyAdapter
from .ttflows import TTFlowsAdapter
from .voapi import VoApiAdapter


ADAPTERS = {
    "new-api": NewApiAdapter,
    "sevnx": SevnxAdapter,
    "voapi": VoApiAdapter,
    "ttflows": TTFlowsAdapter,
    "tokaify": TokaifyAdapter,
}


def adapter_from_fixture(document: Mapping[str, Any]) -> SiteFamilyAdapter:
    family = str(document.get("family") or "")
    adapter_type = ADAPTERS.get(family)
    if adapter_type is None:
        raise SiteAdapterFailure(
            "unsupported_capability",
            f"panel family {family or '<unset>'} is not verified",
        )
    return adapter_type(document)


__all__ = ["adapter_from_fixture"]
