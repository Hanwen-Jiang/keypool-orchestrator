from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import threading
from typing import Any

from keypool_compat.challenges.task import execute_challenge


FIXTURE_ROOT = Path(__file__).resolve().parents[4] / "testdata" / "fixtures" / "challenges"
FIXTURE_CHALLENGE_TOKEN = "FIXTURE_CHALLENGE_TOKEN"


def provider_fixture() -> dict[str, Any]:
    return json.loads((FIXTURE_ROOT / "provider-lifecycle.json").read_text(encoding="utf-8"))


def request(tmp_path: Path, challenge_type: str, *, interactive: bool = False) -> dict[str, Any]:
    return {
        "schemaVersion": "v1",
        "protocolVersion": "keypool.worker/v1",
        "jobId": "job-challenge-fixture",
        "attemptId": f"attempt-challenge-{challenge_type}",
        "taskType": "challenge.solve",
        "deadline": (datetime.now(timezone.utc) + timedelta(seconds=60))
        .isoformat()
        .replace("+00:00", "Z"),
        "runDirectory": str(tmp_path),
        "config": {
            "mode": "fixture",
            "providerId": "2captcha",
            "providerFixture": provider_fixture(),
            "challenge": {
                "type": challenge_type,
                "websiteURL": "https://fixture-site.invalid/register",
                "siteKey": "0x4AAAAAAFIXTUREWorkerKey",
                "interactive": interactive,
            },
        },
        "transientSecrets": {
            "fixture.turnstile.solution": FIXTURE_CHALLENGE_TOKEN,
        },
        "leases": [],
    }


def test_challenge_task_writes_token_to_owner_only_artifact(tmp_path: Path) -> None:
    result = execute_challenge(request(tmp_path, "turnstile"), threading.Event())

    assert result["status"] == "succeeded"
    output = result["outputs"][0]
    assert output["kind"] == "challenge-solution"
    assert output["challengeType"] == "turnstile"
    assert output["tokenRef"].startswith("file://")
    token_path = Path(output["tokenRef"].removeprefix("file://"))
    assert token_path.read_text(encoding="utf-8").strip() == FIXTURE_CHALLENGE_TOKEN
    assert token_path.stat().st_mode & 0o777 == 0o600
    assert FIXTURE_CHALLENGE_TOKEN not in json.dumps(result)


def test_challenge_task_preserves_unsupported_and_manual_outcomes(tmp_path: Path) -> None:
    unsupported = execute_challenge(request(tmp_path / "unsupported", "slide"), threading.Event())
    assert unsupported["status"] == "failed"
    assert unsupported["error"]["category"] == "unsupported_capability"

    manual = execute_challenge(
        request(tmp_path / "manual", "funcaptcha", interactive=True),
        threading.Event(),
    )
    assert manual["status"] == "failed"
    assert manual["error"]["category"] == "manual_required"
    assert manual["retry"]["resumeCheckpoint"] == "challenge.funcaptcha"


def test_challenge_task_writes_tencent_frontend_fields_to_secret_artifact(
    tmp_path: Path,
) -> None:
    task_request = request(tmp_path, "tencent")
    task_request["transientSecrets"].update(
        {
            "fixture.tencent.ticket": "FIXTURE_TICKET",
            "fixture.tencent.randstr": "FIXTURE_RANDSTR",
            "fixture.tencent.app_id": "197704874",
        }
    )

    result = execute_challenge(task_request, threading.Event())

    assert result["status"] == "succeeded"
    fields_path = Path(result["outputs"][0]["fieldsRef"].removeprefix("file://"))
    assert json.loads(fields_path.read_text(encoding="utf-8")) == {
        "tencent_captcha_app_id": "197704874",
        "tencent_captcha_randstr": "FIXTURE_RANDSTR",
        "tencent_captcha_ticket": "FIXTURE_TICKET",
    }
    encoded = json.dumps(result)
    assert "FIXTURE_TICKET" not in encoded
    assert "FIXTURE_RANDSTR" not in encoded
