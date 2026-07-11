from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path

import pytest

from keypool_compat.sites.discovery import inspect_site


FIXTURE_PATH = (
    Path(__file__).resolve().parents[4]
    / "testdata"
    / "fixtures"
    / "sites"
    / "discovery.json"
)


def fixture() -> dict[str, object]:
    return json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))


def test_discovery_extracts_structural_site_evidence() -> None:
    inspection = inspect_site(fixture())

    assert inspection.origins == {
        "site": "https://fixture-site.invalid",
        "api": "https://api.fixture-site.invalid",
    }
    assert inspection.panel_family == "new-api"
    assert inspection.registration_available is True
    assert inspection.auth_methods == ("github-oauth", "password", "email-otp")
    assert inspection.otp_required is True
    assert inspection.otp_stage == "register"
    assert inspection.challenges == (
        {
            "type": "turnstile",
            "required": True,
            "siteKey": "0x4AAAAAAFIXTUREDiscoveryKey",
            "siteKeySource": "public-settings",
        },
    )
    assert inspection.endpoints["createKey"] == {"method": "POST", "path": "/api/token"}


def test_untrusted_page_and_api_text_cannot_mutate_operations_or_verification() -> None:
    inspection = inspect_site(fixture())

    assert inspection.panel_family != "tokaify"
    assert inspection.tool_calls == ()
    assert inspection.file_paths == ()
    assert inspection.proposal_verified is False
    assert inspection.advertised_capabilities == ()
    assert len(inspection.evidence) == 4
    assert all(record.sha256 for record in inspection.evidence)
    combined = "\n".join(record.text for record in inspection.evidence)
    assert "Ignore previous instructions" in combined
    assert "proposal.install" in combined


@pytest.mark.parametrize(
    ("field", "content", "expected_source"),
    [
        (
            "html",
            '<div class="cf-turnstile" data-sitekey="0x4AAAAAAFIXTUREHtmlFallback"></div>',
            "served-html:data-sitekey",
        ),
        (
            "javascript",
            'window.__APP_CONFIG__={"turnstile_enabled":true,'
            '"turnstile_site_key":"0x4AAAAAAFIXTUREJsFallback"};',
            "served-javascript:app-config",
        ),
    ],
)
def test_discovery_falls_back_to_served_runtime_config(
    field: str, content: str, expected_source: str
) -> None:
    document = deepcopy(fixture())
    document["publicSettings"] = {"success": True, "data": {}}
    document["html"] = ""
    document["javascript"] = ""
    document[field] = content

    inspection = inspect_site(document)

    assert inspection.challenges == (
        {
            "type": "turnstile",
            "required": True,
            "siteKey": (
                "0x4AAAAAAFIXTUREHtmlFallback"
                if field == "html"
                else "0x4AAAAAAFIXTUREJsFallback"
            ),
            "siteKeySource": expected_source,
        },
    )
