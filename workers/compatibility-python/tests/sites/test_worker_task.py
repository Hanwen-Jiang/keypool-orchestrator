from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import threading
from typing import Any

from keypool_compat.sites.task import execute_family, execute_inspection


FIXTURE_ROOT = Path(__file__).resolve().parents[4] / "testdata" / "fixtures" / "sites"
FIXTURE_ACCOUNT_SECRET = "FIXTURE_ACCOUNT_SECRET"
FIXTURE_OTP_VALUE = "F1X2T3"


def load_fixture(name: str) -> dict[str, Any]:
    return json.loads((FIXTURE_ROOT / name).read_text(encoding="utf-8"))


def base_request(tmp_path: Path, task_type: str, config: dict[str, Any]) -> dict[str, Any]:
    return {
        "schemaVersion": "v1",
        "protocolVersion": "keypool.worker/v1",
        "jobId": f"job-{task_type.replace('.', '-')}",
        "attemptId": f"attempt-{task_type.replace('.', '-')}",
        "taskType": task_type,
        "deadline": (datetime.now(timezone.utc) + timedelta(seconds=60))
        .isoformat()
        .replace("+00:00", "Z"),
        "runDirectory": str(tmp_path),
        "config": config,
        "transientSecrets": {},
        "leases": [],
    }


def test_site_inspection_task_keeps_untrusted_text_as_data() -> None:
    task_request = base_request(Path("/tmp/unused-fixture"), "site.inspect", load_fixture("discovery.json"))

    result = execute_inspection(task_request, threading.Event())

    assert result["status"] == "succeeded"
    inspection = result["outputs"][0]["inspection"]
    assert inspection["panelFamily"] == "new-api"
    assert inspection["proposalVerified"] is False
    assert inspection["toolCalls"] == []
    assert inspection["filePaths"] == []


def test_site_family_task_requires_lease_and_returns_key_reference(tmp_path: Path) -> None:
    fixture = load_fixture("new-api.json")
    config = {
        "siteFixture": fixture,
        "identity": {
            "resourceId": "mailbox-fixture",
            "addressSecret": "fixture.site.address",
            "accountSecret": "fixture.site.account",
            "otpSecret": "fixture.site.otp",
        },
        "selectedGroupId": fixture["expected"]["groupId"],
        "keyOptions": {"name": "fixture-key"},
    }
    task_request = base_request(tmp_path, "site.family.execute", config)
    task_request["transientSecrets"] = {
        "fixture.site.address": "fixture.user@recipient.invalid",
        "fixture.site.account": FIXTURE_ACCOUNT_SECRET,
        "fixture.site.otp": FIXTURE_OTP_VALUE,
    }

    no_lease = execute_family(task_request, threading.Event())
    assert no_lease["status"] == "failed"
    assert no_lease["error"]["details"]["field"] == "leases"

    task_request["leases"] = [
        {
            "leaseId": "lease-mailbox-fixture",
            "resourceType": "mailbox",
            "resourceId": "mailbox-fixture",
            "expiresAt": task_request["deadline"],
        }
    ]
    result = execute_family(task_request, threading.Event())

    assert result["status"] == "succeeded"
    output = result["outputs"][0]
    assert output["kind"] == "site-key-candidate"
    assert output["secretRef"].startswith("file://")
    secret_path = Path(output["secretRef"].removeprefix("file://"))
    assert secret_path.read_text(encoding="utf-8").strip() == fixture["expected"]["key"]
    assert secret_path.stat().st_mode & 0o777 == 0o600
    encoded = json.dumps(result)
    for forbidden in (
        "fixture.user@recipient.invalid",
        FIXTURE_ACCOUNT_SECRET,
        FIXTURE_OTP_VALUE,
        fixture["expected"]["key"],
    ):
        assert forbidden not in encoded
    assert_no_sink_ownership(result)


def test_site_family_task_does_not_require_otp_when_site_disables_it(tmp_path: Path) -> None:
    fixture = deepcopy(load_fixture("new-api.json"))
    fixture["otpRequired"] = False
    config = {
        "siteFixture": fixture,
        "identity": {
            "resourceId": "mailbox-fixture",
            "addressSecret": "fixture.site.address",
            "accountSecret": "fixture.site.account",
        },
        "selectedGroupId": fixture["expected"]["groupId"],
        "keyOptions": {"name": "fixture-key"},
    }
    task_request = base_request(tmp_path, "site.family.execute", config)
    task_request["transientSecrets"] = {
        "fixture.site.address": "fixture.user@recipient.invalid",
        "fixture.site.account": FIXTURE_ACCOUNT_SECRET,
    }
    task_request["leases"] = [
        {
            "leaseId": "lease-mailbox-fixture",
            "resourceType": "mailbox",
            "resourceId": "mailbox-fixture",
            "expiresAt": task_request["deadline"],
        }
    ]

    result = execute_family(task_request, threading.Event())

    assert result["status"] == "succeeded"
    assert result["outputs"][0]["secretRef"].startswith("file://")


def assert_no_sink_ownership(value: Any) -> None:
    forbidden = {"delivery", "deliveries", "sink", "sinks", "upload", "uploads"}
    if isinstance(value, dict):
        for key, child in value.items():
            assert key.lower() not in forbidden
            assert_no_sink_ownership(child)
    elif isinstance(value, list):
        for child in value:
            assert_no_sink_ownership(child)
