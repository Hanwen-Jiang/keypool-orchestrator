from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import threading
from typing import Any

from keypool_compat.mail.task import execute_mail_otp


FIXTURE_ROOT = Path(__file__).resolve().parents[4] / "testdata" / "fixtures" / "mail"
FIXTURE_OTP_VALUE = "F1X2T3"


def fixture() -> dict[str, Any]:
    return json.loads((FIXTURE_ROOT / "otp-messages.json").read_text(encoding="utf-8"))


def request(run_directory: Path, *, leases: list[dict[str, str]]) -> dict[str, Any]:
    data = fixture()
    deadline = datetime.now(timezone.utc) + timedelta(seconds=60)
    return {
        "schemaVersion": "v1",
        "protocolVersion": "keypool.worker/v1",
        "jobId": "job-mail-otp-fixture",
        "attemptId": "attempt-mail-otp-fixture",
        "taskType": "mail.otp.poll",
        "deadline": deadline.isoformat().replace("+00:00", "Z"),
        "runDirectory": str(run_directory),
        "config": {
            "messageSource": "mail-api",
            "address": {
                "resourceId": data["address"]["resourceId"],
                "addressSecret": "fixture.mail.address",
            },
            "site": data["site"],
            "snapshotMessageIds": ["message-old"],
            "apiMapping": data["apiMapping"],
            "fixture": {"messages": data["after"]},
        },
        "transientSecrets": {
            "fixture.mail.address": data["address"]["address"],
        },
        "leases": leases,
    }


def mailbox_lease() -> dict[str, str]:
    return {
        "leaseId": "lease-mailbox-fixture",
        "resourceType": "mailbox",
        "resourceId": "mailbox-fixture",
        "expiresAt": (datetime.now(timezone.utc) + timedelta(seconds=60))
        .isoformat()
        .replace("+00:00", "Z"),
    }


def test_mail_otp_task_requires_matching_mailbox_lease(tmp_path: Path) -> None:
    result = execute_mail_otp(request(tmp_path, leases=[]), threading.Event())

    assert result["status"] == "failed"
    assert result["error"]["category"] == "invalid_config"
    assert result["error"]["details"]["field"] == "leases"
    assert not (tmp_path / "artifacts").exists()


def test_mail_otp_task_returns_secret_reference_and_claim_update(tmp_path: Path) -> None:
    task_request = request(tmp_path, leases=[mailbox_lease()])

    result = execute_mail_otp(task_request, threading.Event())

    assert result["status"] == "succeeded"
    output = result["outputs"][0]
    assert output["kind"] == "mail-otp"
    assert output["messageId"] == "message-new"
    assert output["valueRef"].startswith("file://")
    artifact_path = Path(output["valueRef"].removeprefix("file://"))
    assert artifact_path.read_text(encoding="utf-8").strip() == FIXTURE_OTP_VALUE
    assert artifact_path.stat().st_mode & 0o777 == 0o600
    assert artifact_path.is_relative_to(tmp_path.resolve())
    assert result["diagnostics"]["artifactRefs"] == [output["secretArtifactRef"]]
    update = result["resourceUpdates"][0]
    assert update["resourceType"] == "mail-message"
    assert update["state"] == "claimed"
    assert update["data"]["mailboxResourceId"] == "mailbox-fixture"
    encoded = json.dumps(result)
    assert FIXTURE_OTP_VALUE not in encoded
    assert "fixture.user@recipient.invalid" not in encoded
    assert_no_sink_ownership(result)


def assert_no_sink_ownership(value: Any) -> None:
    forbidden = {"delivery", "deliveries", "sink", "sinks", "upload", "uploads"}
    if isinstance(value, dict):
        for key, child in value.items():
            assert key.lower() not in forbidden
            assert_no_sink_ownership(child)
    elif isinstance(value, list):
        for child in value:
            assert_no_sink_ownership(child)
