from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import threading
from typing import Any

import pytest

import keypool_compat.mail.task as mail_task
from keypool_compat.mail.api import MailTransportError
from keypool_compat.mail.contracts import RawMail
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
            "mode": "fixture",
            "phase": "poll",
            "identityRef": "identity-mail-fixture",
            "purpose": "site-registration",
            "snapshotResourceId": "snapshot-mail-fixture",
            "messageSource": "mail-api",
            "address": {
                "resourceId": data["address"]["resourceId"],
                "addressSecret": "fixture.mail.address",
            },
            "site": data["site"],
            "snapshot": {
                "resourceId": "snapshot-mail-fixture",
                "mailboxResourceId": data["address"]["resourceId"],
                "identityRef": "identity-mail-fixture",
                "purpose": "site-registration",
                "messageIds": ["message-old"],
                "capturedAt": data["site"]["requestedAfter"],
            },
            "fixture": {
                "apiMapping": data["apiMapping"],
                "messages": data["after"],
            },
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
    assert update["data"]["identityRef"] == "identity-mail-fixture"
    assert update["data"]["purpose"] == "site-registration"
    assert update["data"]["snapshotResourceId"] == "snapshot-mail-fixture"
    encoded = json.dumps(result)
    assert FIXTURE_OTP_VALUE not in encoded
    assert "fixture.user@recipient.invalid" not in encoded
    assert_no_sink_ownership(result)


def test_mail_task_normalizes_one_file_secret_line_ending(tmp_path: Path) -> None:
    task_request = request(tmp_path, leases=[mailbox_lease()])
    task_request["transientSecrets"]["fixture.mail.address"] += "\n"

    result = execute_mail_otp(task_request, threading.Event())

    assert result["status"] == "succeeded"


def test_mail_snapshot_returns_bound_ids_without_secret_artifact(tmp_path: Path) -> None:
    task_request = request(tmp_path, leases=[mailbox_lease()])
    data = fixture()
    task_request["config"]["phase"] = "snapshot"
    task_request["config"]["fixture"]["messages"] = data["before"]
    del task_request["config"]["snapshot"]

    result = execute_mail_otp(task_request, threading.Event())

    assert result["status"] == "succeeded"
    assert result["diagnostics"]["artifactRefs"] == []
    assert not (tmp_path / "artifacts").exists()
    output = result["outputs"][0]
    assert output == {
        "kind": "mail-snapshot",
        "resourceId": "snapshot-mail-fixture",
        "mailboxResourceId": "mailbox-fixture",
        "identityRef": "identity-mail-fixture",
        "purpose": "site-registration",
        "messageIds": ["message-old"],
        "capturedAt": output["capturedAt"],
    }
    update = result["resourceUpdates"][0]
    assert update["resourceType"] == "mail-snapshot"
    assert update["resourceId"] == output["resourceId"]
    assert update["data"] == {
        "mailboxResourceId": output["mailboxResourceId"],
        "identityRef": output["identityRef"],
        "purpose": output["purpose"],
        "messageIds": output["messageIds"],
        "capturedAt": output["capturedAt"],
    }


def test_mail_task_rejects_foreign_snapshot_and_unknown_fields(tmp_path: Path) -> None:
    foreign = request(tmp_path / "foreign", leases=[mailbox_lease()])
    foreign["config"]["snapshot"]["identityRef"] = "identity-other"
    foreign_result = execute_mail_otp(foreign, threading.Event())

    unknown = request(tmp_path / "unknown", leases=[mailbox_lease()])
    unknown["config"]["guessProvider"] = True
    unknown_result = execute_mail_otp(unknown, threading.Event())

    assert foreign_result["status"] == "failed"
    assert foreign_result["error"]["category"] == "invalid_config"
    assert unknown_result["status"] == "failed"
    assert unknown_result["error"]["category"] == "invalid_config"
    assert not (tmp_path / "foreign" / "artifacts").exists()
    assert not (tmp_path / "unknown" / "artifacts").exists()


def test_mail_task_rejects_expired_or_duplicate_mailbox_leases(tmp_path: Path) -> None:
    expired_lease = mailbox_lease()
    expired_lease["expiresAt"] = "2020-01-01T00:00:00Z"
    expired = execute_mail_otp(
        request(tmp_path / "expired", leases=[expired_lease]), threading.Event()
    )
    duplicated = execute_mail_otp(
        request(tmp_path / "duplicated", leases=[mailbox_lease(), mailbox_lease()]),
        threading.Event(),
    )

    assert expired["error"]["details"]["field"] == "leases"
    assert duplicated["error"]["details"]["field"] == "leases"


def test_mail_task_keeps_fixture_and_live_transport_fields_disjoint(tmp_path: Path) -> None:
    fixture_with_live = request(tmp_path / "fixture-live", leases=[mailbox_lease()])
    fixture_with_live["config"]["imap"] = {"host": "mail.invalid"}

    live_with_fixture = request(tmp_path / "live-fixture", leases=[mailbox_lease()])
    live_with_fixture["config"]["mode"] = "live"
    live_with_fixture["config"]["api"] = {}

    fixture_result = execute_mail_otp(fixture_with_live, threading.Event())
    live_result = execute_mail_otp(live_with_fixture, threading.Event())

    assert fixture_result["status"] == "failed"
    assert fixture_result["error"]["category"] == "invalid_config"
    assert live_result["status"] == "failed"
    assert live_result["error"]["category"] == "invalid_config"
    assert not (tmp_path / "fixture-live" / "artifacts").exists()
    assert not (tmp_path / "live-fixture" / "artifacts").exists()


def test_mail_task_observes_cancellation_before_transport_use(tmp_path: Path) -> None:
    cancel = threading.Event()
    cancel.set()

    result = execute_mail_otp(request(tmp_path, leases=[mailbox_lease()]), cancel)

    assert result["status"] == "cancelled"
    assert not (tmp_path / "artifacts").exists()


def test_live_api_task_uses_only_selected_request_scoped_transport(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = fixture()
    task_request = request(tmp_path, leases=[mailbox_lease()])
    task_request["config"]["mode"] = "live"
    del task_request["config"]["fixture"]
    task_request["config"]["api"] = live_api_mapping(data["apiMapping"])
    constructed = 0

    def transport() -> mail_task.FixtureApiTransport:
        nonlocal constructed
        constructed += 1
        return mail_task.FixtureApiTransport(data["after"])

    monkeypatch.setattr(mail_task, "CurlCffiTransport", transport)

    result = execute_mail_otp(task_request, threading.Event())

    assert result["status"] == "succeeded"
    assert constructed == 1
    assert "fixture" not in task_request["config"]


def test_live_api_transport_failure_is_typed_without_provider_text(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = fixture()
    task_request = request(tmp_path, leases=[mailbox_lease()])
    task_request["config"]["mode"] = "live"
    del task_request["config"]["fixture"]
    task_request["config"]["api"] = live_api_mapping(data["apiMapping"])

    class FailingTransport:
        def request(self, **_request: Any) -> dict[str, Any]:
            raise MailTransportError

    monkeypatch.setattr(mail_task, "CurlCffiTransport", FailingTransport)

    result = execute_mail_otp(task_request, threading.Event())

    assert result["status"] == "failed"
    assert result["error"] == {
        "category": "transient_network",
        "message": "live mail transport is temporarily unavailable",
        "retryable": True,
        "details": {"field": "mail.transport"},
    }
    assert result["retry"] == {
        "recommended": True,
        "category": "transient_network",
        "delayMs": 1000,
    }
    assert "provider" not in json.dumps(result).lower()


@pytest.mark.parametrize(
    ("source", "field", "transport_name", "transport_config"),
    [
        (
            "imap",
            "imap",
            "StdlibImapTransport",
            {
                "host": "imap.fixture.invalid",
                "port": 993,
                "tlsMode": "implicit",
                "folder": "INBOX",
                "timeoutMs": 12000,
                "maxMessages": 100,
                "maxMessageBytes": 1048576,
            },
        ),
        (
            "pop3",
            "pop3",
            "StdlibPop3Transport",
            {
                "host": "pop.fixture.invalid",
                "port": 995,
                "tlsMode": "implicit",
                "timeoutMs": 12000,
                "maxMessages": 100,
                "maxMessageBytes": 1048576,
            },
        ),
    ],
)
def test_live_stdlib_task_uses_only_the_selected_mail_transport(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    source: str,
    field: str,
    transport_name: str,
    transport_config: dict[str, Any],
) -> None:
    data = fixture()
    task_request = request(tmp_path, leases=[mailbox_lease()])
    task_request["config"]["mode"] = "live"
    task_request["config"]["messageSource"] = source
    task_request["config"]["address"]["authSecret"] = "live.mail.auth"
    task_request["transientSecrets"]["live.mail.auth"] = "FIXTURE_MAIL_AUTH"
    del task_request["config"]["fixture"]
    task_request["config"][field] = transport_config
    raw_messages = [
        RawMail(
            message_id=item["id"],
            content=(FIXTURE_ROOT / item["emlFile"]).read_bytes(),
        )
        for item in data["after"]
    ]
    constructed = 0

    class RawTransport:
        def list_messages(self, _lease: object) -> list[RawMail]:
            return raw_messages

    def transport(_config: object, **_options: Any) -> RawTransport:
        nonlocal constructed
        constructed += 1
        return RawTransport()

    monkeypatch.setattr(mail_task, transport_name, transport)

    result = execute_mail_otp(task_request, threading.Event())

    assert result["status"] == "succeeded"
    assert result["outputs"][0]["messageId"] == "message-new"
    assert constructed == 1


def test_live_stdlib_task_rejects_missing_auth_before_transport_construction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    task_request = request(tmp_path, leases=[mailbox_lease()])
    task_request["config"]["mode"] = "live"
    task_request["config"]["messageSource"] = "imap"
    del task_request["config"]["fixture"]
    task_request["config"]["imap"] = {
        "host": "imap.fixture.invalid",
        "port": 993,
        "tlsMode": "implicit",
        "folder": "INBOX",
        "timeoutMs": 12000,
        "maxMessages": 100,
        "maxMessageBytes": 1048576,
    }
    constructed = 0

    def transport(*_args: Any, **_options: Any) -> object:
        nonlocal constructed
        constructed += 1
        return object()

    monkeypatch.setattr(mail_task, "StdlibImapTransport", transport)

    result = execute_mail_otp(task_request, threading.Event())

    assert result["status"] == "failed"
    assert result["error"]["category"] == "invalid_config"
    assert result["error"]["details"]["field"] == "address.authSecret"
    assert constructed == 0


def live_api_mapping(fixture_mapping: dict[str, Any]) -> dict[str, Any]:
    return {
        **fixture_mapping,
        "allowInsecureHTTP": False,
        "timeoutMs": 12000,
        "pollIntervalMs": 100,
        "maxPages": 3,
        "maxResponseBytes": 65536,
        "maxMessages": 50,
        "successStatusCodes": [200],
    }


def assert_no_sink_ownership(value: Any) -> None:
    forbidden = {"delivery", "deliveries", "sink", "sinks", "upload", "uploads"}
    if isinstance(value, dict):
        for key, child in value.items():
            assert key.lower() not in forbidden
            assert_no_sink_ownership(child)
    elif isinstance(value, list):
        for child in value:
            assert_no_sink_ownership(child)
