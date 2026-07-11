from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
from typing import Any

import pytest

from keypool_compat.sites.contracts import RegistrationInput, SiteAdapterFailure
from keypool_compat.sites.families import adapter_from_fixture


FIXTURE_ROOT = Path(__file__).resolve().parents[4] / "testdata" / "fixtures" / "sites"
FAMILY_FIXTURES = ["new-api.json", "sevnx.json", "voapi.json", "ttflows.json", "tokaify.json"]
FIXTURE_ACCOUNT_SECRET = "FIXTURE_ACCOUNT_SECRET"
FIXTURE_OTP_VALUE = "F1X2T3"


def load_fixture(name: str) -> dict[str, Any]:
    return json.loads((FIXTURE_ROOT / name).read_text(encoding="utf-8"))


@pytest.mark.parametrize("fixture_name", FAMILY_FIXTURES)
def test_site_family_contract(fixture_name: str) -> None:
    fixture = load_fixture(fixture_name)
    adapter = adapter_from_fixture(fixture)
    registration = RegistrationInput(
        address="fixture.user@recipient.invalid",
        account_secret=FIXTURE_ACCOUNT_SECRET,
        otp=FIXTURE_OTP_VALUE,
    )

    preflight = adapter.preflight()
    assert preflight.registration_available is True
    if fixture["otpRequired"]:
        assert adapter.send_otp(registration.address, challenge_fields={}) is True
    registered = adapter.register(registration)
    recovered = adapter.login(registration.address, registration.account_secret)
    groups = adapter.discover_groups(recovered)
    expected_group = str(fixture["expected"]["groupId"])
    assert expected_group in {group.group_id for group in groups}
    key_record = adapter.create_key(recovered, expected_group, {"name": "fixture-key"})
    candidate = adapter.reveal_key(recovered, key_record)
    probes = adapter.probes(recovered, candidate)

    assert registered.user_id
    assert recovered.user_id
    assert candidate.group_id == expected_group
    assert candidate.reveal() == fixture["expected"]["key"]
    assert probes.key_health is True
    assert probes.models == ("fixture-model",)


def test_unknown_family_and_response_shape_are_typed_unsupported() -> None:
    unknown = load_fixture("new-api.json")
    unknown["family"] = "mystery-family"
    with pytest.raises(SiteAdapterFailure) as family_error:
        adapter_from_fixture(unknown)
    assert family_error.value.category == "unsupported_capability"

    malformed = load_fixture("new-api.json")
    malformed["responses"]["createKey"] = {"unexpected": True}
    adapter = adapter_from_fixture(malformed)
    session = adapter.login("fixture.user@recipient.invalid", FIXTURE_ACCOUNT_SECRET)
    with pytest.raises(SiteAdapterFailure) as response_error:
        adapter.create_key(session, "gpt-pro", {"name": "fixture-key"})
    assert response_error.value.category == "unsupported_capability"


def test_unknown_preflight_shape_is_typed_unsupported() -> None:
    malformed = load_fixture("new-api.json")
    malformed["responses"]["preflight"] = {
        "success": True,
        "data": {"unexpected": True},
    }
    adapter = adapter_from_fixture(malformed)

    with pytest.raises(SiteAdapterFailure) as captured:
        adapter.preflight()

    assert captured.value.category == "unsupported_capability"


def test_tokaify_hcaptcha_requirement_is_resumable_manual() -> None:
    fixture = deepcopy(load_fixture("tokaify.json"))
    fixture["responses"]["sendOtp"] = {
        "success": False,
        "code": "HCAPTCHA_REQUIRED",
        "data": {"risk_request_id": "FIXTURE_RISK_REQUEST"},
    }
    adapter = adapter_from_fixture(fixture)

    with pytest.raises(SiteAdapterFailure) as captured:
        adapter.send_otp("fixture.user@recipient.invalid", challenge_fields={})

    assert captured.value.category == "manual_required"
    assert captured.value.checkpoint == "challenge.hcaptcha"
