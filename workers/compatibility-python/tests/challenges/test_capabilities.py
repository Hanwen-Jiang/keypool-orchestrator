from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path

import pytest

from keypool_compat.challenges.contracts import ChallengeFailure, ChallengeRequest
from keypool_compat.challenges.providers.fixture import load_fixture_providers


FIXTURE_PATH = (
    Path(__file__).resolve().parents[4]
    / "testdata"
    / "fixtures"
    / "challenges"
    / "provider-lifecycle.json"
)


def providers() -> dict[str, object]:
    document = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    return {provider.manifest.provider_id: provider for provider in load_fixture_providers(document)}


def test_manifest_advertises_only_complete_fixture_lifecycles() -> None:
    registry = providers()

    assert set(registry["2captcha"].manifest.capabilities) == {
        "turnstile",
        "hcaptcha",
        "tencent",
        "gocaptcha-coordinates",
    }
    assert set(registry["yescaptcha"].manifest.capabilities) == {"turnstile", "hcaptcha"}
    assert registry["capsolver"].manifest.capabilities == ()
    assert registry["2captcha"].token_ref is None


def test_manifest_rejects_unknown_types_and_lifecycles_without_a_solution() -> None:
    document = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    altered = deepcopy(document)
    capabilities = altered["providers"][0]["capabilities"]
    lifecycle = {
        "create": {"status": "accepted", "taskId": "fixture-task"},
        "poll": {"status": "ready", "tokenInputName": "fixture.solution"},
        "cancel": {"status": "cancelled"},
    }
    capabilities["invented-challenge"] = lifecycle
    capabilities["slide"] = {
        "create": {"status": "accepted"},
        "poll": {"status": "ready"},
        "cancel": {"status": "cancelled"},
    }

    provider = load_fixture_providers(altered)[0]

    assert "invented-challenge" not in provider.manifest.capabilities
    assert "slide" not in provider.manifest.capabilities


def test_missing_capability_returns_typed_unsupported_error() -> None:
    provider = providers()["2captcha"]

    with pytest.raises(ChallengeFailure) as captured:
        provider.solve(
            ChallengeRequest(
                challenge_type="slide",
                website_url="https://fixture-site.invalid/register",
            )
        )

    assert captured.value.category == "unsupported_capability"
    assert captured.value.resume_checkpoint == ""


def test_interactive_only_path_returns_resumable_manual_error() -> None:
    provider = providers()["2captcha"]

    with pytest.raises(ChallengeFailure) as captured:
        provider.solve(
            ChallengeRequest(
                challenge_type="funcaptcha",
                website_url="https://fixture-site.invalid/register",
                interactive=True,
            )
        )

    assert captured.value.category == "manual_required"
    assert captured.value.resume_checkpoint == "challenge.funcaptcha"
