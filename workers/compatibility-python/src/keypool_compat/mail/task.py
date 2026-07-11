from __future__ import annotations

from datetime import datetime, timezone
import os
from pathlib import Path
import re
import threading
from typing import Any, Mapping

from .api import ApiMailProvider, ApiMapping
from .contracts import (
    AddressRef,
    MailCancelledError,
    MailSnapshot,
    MailTimeoutError,
    SiteContext,
    parse_datetime,
)
from .correlation import ClaimRegistry


SAFE_ARTIFACT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


class FixtureApiTransport:
    def __init__(self, messages: list[Mapping[str, Any]]) -> None:
        self._messages = messages

    def request(self, **_request: Any) -> Mapping[str, Any]:
        return {"data": {"messages": self._messages, "next_cursor": ""}}


def execute_mail_otp(request: dict[str, Any], cancel: threading.Event) -> dict[str, Any]:
    config = request.get("config")
    if not isinstance(config, dict):
        return failed(request, "invalid_config", "mail OTP configuration is required", "config")
    address_config = config.get("address")
    if not isinstance(address_config, dict):
        return failed(request, "invalid_config", "mail address input is required", "address")
    resource_id = str(address_config.get("resourceId") or "")
    if not matching_mailbox_lease(request.get("leases"), resource_id):
        return failed(
            request,
            "invalid_config",
            "mail OTP polling requires a matching mailbox lease",
            "leases",
        )
    secrets = request.get("transientSecrets")
    if not isinstance(secrets, dict):
        return failed(request, "invalid_config", "mail transient inputs are required", "address")
    address_input = str(address_config.get("addressSecret") or "")
    address = secrets.get(address_input)
    auth_input = str(address_config.get("authSecret") or "")
    auth_material = secrets.get(auth_input, "") if auth_input else ""
    if not isinstance(address, str) or "@" not in address:
        return failed(request, "invalid_config", "mail address input is invalid", "address")
    if not isinstance(auth_material, str):
        return failed(request, "invalid_config", "mail auth input is invalid", "address")
    if config.get("messageSource") != "mail-api":
        return failed(
            request,
            "unsupported_capability",
            "fixture mail task supports only declarative mail-api input",
            "messageSource",
        )
    try:
        site_value = config.get("site")
        mapping_value = config.get("apiMapping")
        fixture_value = config.get("fixture")
        if not isinstance(site_value, Mapping) or not isinstance(mapping_value, Mapping):
            raise ValueError("site and API mapping are required")
        if not isinstance(fixture_value, Mapping):
            raise ValueError("fixture messages are required")
        raw_messages = fixture_value.get("messages")
        if not isinstance(raw_messages, list) or not all(
            isinstance(message, Mapping) for message in raw_messages
        ):
            raise ValueError("fixture messages must be objects")
        site = SiteContext.from_mapping(site_value)
        claims = ClaimRegistry(
            (resource_id, str(message_id))
            for message_id in config.get("claimedMessageIds", [])
            if str(message_id)
        )
        provider = ApiMailProvider(
            FixtureApiTransport(raw_messages),
            ApiMapping.from_mapping(mapping_value),
            claims=claims,
            cancelled=cancel.is_set,
        )
        lease = provider.acquire(
            AddressRef(
                resource_id=resource_id,
                address=address,
                auth_material=auth_material,
            )
        )
        snapshot_ids = config.get("snapshotMessageIds", [])
        if not isinstance(snapshot_ids, list):
            raise ValueError("snapshot message IDs must be an array")
        snapshot = MailSnapshot(
            message_ids=frozenset(str(message_id) for message_id in snapshot_ids),
            captured_at=site.requested_after,
        )
        code = provider.poll(
            lease,
            snapshot,
            site,
            deadline=parse_datetime(str(request.get("deadline") or "")),
        )
        artifact_ref, value_ref = write_secret_artifact(
            str(request.get("runDirectory") or ""),
            "mail-otp",
            code.reveal(),
        )
    except MailCancelledError:
        return cancelled(request)
    except MailTimeoutError:
        return failed(
            request,
            "manual_required",
            "mail OTP polling reached its deadline",
            "mail.otp",
            resume_checkpoint="mail.otp.resend",
        )
    except ValueError:
        return failed(request, "invalid_config", "mail OTP input was rejected", "config")
    except Exception:
        return failed(request, "fatal", "mail OTP task failed", "task")

    claimed_at = utc_now()
    return {
        "schemaVersion": "v1",
        "jobId": request["jobId"],
        "attemptId": request["attemptId"],
        "status": "succeeded",
        "outputs": [
            {
                "kind": "mail-otp",
                "mailboxResourceId": resource_id,
                "messageId": code.message_id,
                "valueRef": value_ref,
                "secretArtifactRef": artifact_ref,
            }
        ],
        "resourceUpdates": [
            {
                "resourceType": "mail-message",
                "resourceId": f"{resource_id}:{code.message_id}",
                "action": "create",
                "state": "claimed",
                "data": {
                    "mailboxResourceId": resource_id,
                    "messageId": code.message_id,
                    "siteId": site.site_id,
                    "claimedAt": claimed_at,
                },
            }
        ],
        "diagnostics": {
            "summary": "mail OTP retrieved",
            "artifactRefs": [artifact_ref],
            "fields": {"messageId": code.message_id},
        },
        "retry": {"recommended": False},
    }


def matching_mailbox_lease(leases: Any, resource_id: str) -> bool:
    return bool(
        resource_id
        and isinstance(leases, list)
        and any(
            isinstance(lease, dict)
            and lease.get("resourceType") == "mailbox"
            and lease.get("resourceId") == resource_id
            for lease in leases
        )
    )


def write_secret_artifact(run_directory: str, artifact_id: str, value: str) -> tuple[str, str]:
    if not run_directory or not SAFE_ARTIFACT.fullmatch(artifact_id):
        raise ValueError("mail secret artifact path is invalid")
    root = Path(run_directory).resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    root.chmod(0o700)
    artifact_directory = root / "artifacts"
    if artifact_directory.is_symlink():
        raise ValueError("mail artifact directory cannot be a symlink")
    artifact_directory.mkdir(mode=0o700, exist_ok=True)
    artifact_directory.chmod(0o700)
    if artifact_directory.resolve() != artifact_directory:
        raise ValueError("mail artifact directory escapes the run directory")
    target = artifact_directory / f"{artifact_id}.secret"
    if not target.resolve(strict=False).is_relative_to(root):
        raise ValueError("mail artifact escapes the run directory")
    temporary = artifact_directory / f".{artifact_id}.{os.getpid()}.tmp"
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", closefd=True) as handle:
            handle.write(value + "\n")
        os.link(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)
    target.chmod(0o600)
    artifact_ref = f"artifacts/{artifact_id}.secret"
    return artifact_ref, target.as_uri()


def failed(
    request: dict[str, Any],
    category: str,
    summary: str,
    field: str,
    *,
    resume_checkpoint: str = "",
) -> dict[str, Any]:
    return {
        "schemaVersion": "v1",
        "jobId": request.get("jobId", "unknown"),
        "attemptId": request.get("attemptId", "unknown"),
        "status": "failed",
        "outputs": [],
        "resourceUpdates": [],
        "diagnostics": {"summary": summary, "artifactRefs": []},
        "retry": {
            "recommended": False,
            "category": category,
            **({"resumeCheckpoint": resume_checkpoint} if resume_checkpoint else {}),
        },
        "error": {
            "category": category,
            "message": summary,
            "retryable": False,
            "details": {"field": field},
        },
    }


def cancelled(request: dict[str, Any]) -> dict[str, Any]:
    return {
        "schemaVersion": "v1",
        "jobId": request["jobId"],
        "attemptId": request["attemptId"],
        "status": "cancelled",
        "outputs": [],
        "resourceUpdates": [],
        "diagnostics": {"summary": "mail OTP task cancelled", "artifactRefs": []},
        "retry": {"recommended": False},
    }


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
