from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timezone
from hashlib import sha256
import os
from pathlib import Path
import re
import threading
from typing import Any, Mapping

from .api import (
    ApiMailProvider,
    ApiMapping,
    CurlCffiTransport,
    MailAPIDependencyUnavailable,
    MailRemoteShapeError,
    MailTransportError,
)
from .contracts import (
    AddressRef,
    MailCancelledError,
    MailProvider,
    MailSnapshot,
    MailTimeoutError,
    SiteContext,
    parse_datetime,
)
from .correlation import ClaimRegistry
from .imap import ImapConfig, ImapMailProvider, StdlibImapTransport
from .pop3 import Pop3Config, Pop3MailProvider, StdlibPop3Transport


SAFE_ARTIFACT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
SAFE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
SAFE_INPUT = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,127}$")
MAIL_PURPOSES = frozenset(
    {"github-signup", "github-device-verification", "site-registration"}
)
MAX_SNAPSHOT_MESSAGES = 512
MAX_CLAIMED_MESSAGES = 2048
MAX_MESSAGE_ID_BYTES = 512


class MailInputError(ValueError):
    def __init__(self, field: str) -> None:
        super().__init__("mail OTP input was rejected")
        self.field = field


class LiveMailTransportUnavailable(RuntimeError):
    pass


@dataclass(frozen=True)
class BoundSnapshot:
    resource_id: str
    mailbox_resource_id: str
    identity_ref: str
    purpose: str
    message_ids: tuple[str, ...]
    captured_at: datetime


@dataclass(frozen=True)
class MailTaskInput:
    mode: str
    phase: str
    identity_ref: str
    purpose: str
    snapshot_resource_id: str
    message_source: str
    mailbox_resource_id: str
    address: str
    auth_material: str
    site: SiteContext
    fixture: Mapping[str, Any] | None
    live_transport: Mapping[str, Any] | None
    snapshot: BoundSnapshot | None
    claimed_message_ids: tuple[str, ...]


class FixtureApiTransport:
    def __init__(self, messages: list[Mapping[str, Any]]) -> None:
        self._messages = messages

    def request(self, **_request: Any) -> Mapping[str, Any]:
        return {"data": {"messages": self._messages, "next_cursor": ""}}


def execute_mail_otp(request: dict[str, Any], cancel: threading.Event) -> dict[str, Any]:
    try:
        task = decode_mail_task(request)
        if cancel.is_set():
            raise MailCancelledError("mail polling was cancelled")
        claims = ClaimRegistry(
            (task.mailbox_resource_id, message_id)
            for message_id in task.claimed_message_ids
        )
        provider = mail_provider(task, claims, cancel)
        lease = provider.acquire(
            AddressRef(
                resource_id=task.mailbox_resource_id,
                address=task.address,
                auth_material=task.auth_material,
            )
        )
        if task.phase == "snapshot":
            snapshot = provider.snapshot(lease, task.site)
            return snapshot_succeeded(request, task, snapshot)
        if task.snapshot is None:
            raise MailInputError("snapshot")
        snapshot = MailSnapshot(
            message_ids=frozenset(task.snapshot.message_ids),
            captured_at=task.snapshot.captured_at,
        )
        code = provider.poll(
            lease,
            snapshot,
            replace(task.site, requested_after=task.snapshot.captured_at),
            deadline=parse_datetime(str(request.get("deadline") or "")),
        )
        artifact_ref, value_ref = write_secret_artifact(
            str(request.get("runDirectory") or ""),
            f"mail-otp-{task.purpose}",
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
    except MailInputError as exc:
        return failed(request, "invalid_config", "mail OTP input was rejected", exc.field)
    except LiveMailTransportUnavailable:
        return failed(
            request,
            "unsupported_capability",
            "selected live mail transport is unavailable",
            "messageSource",
        )
    except MailAPIDependencyUnavailable:
        return failed(
            request,
            "unsupported_capability",
            "selected live mail transport dependency is unavailable",
            "messageSource",
        )
    except MailTransportError:
        return failed(
            request,
            "transient_network",
            "live mail transport is temporarily unavailable",
            "mail.transport",
            retryable=True,
        )
    except MailRemoteShapeError:
        return failed(
            request,
            "stale_remote_config",
            "live mail response no longer matches the configured mapping",
            "mail.mapping",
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
                "mailboxResourceId": task.mailbox_resource_id,
                "messageId": code.message_id,
                "valueRef": value_ref,
                "secretArtifactRef": artifact_ref,
            }
        ],
        "resourceUpdates": [
            {
                "resourceType": "mail-message",
                "resourceId": mail_message_resource_id(
                    task.mailbox_resource_id, code.message_id
                ),
                "action": "create",
                "state": "claimed",
                "data": {
                    "mailboxResourceId": task.mailbox_resource_id,
                    "messageId": code.message_id,
                    "siteId": task.site.site_id,
                    "identityRef": task.identity_ref,
                    "purpose": task.purpose,
                    "snapshotResourceId": task.snapshot_resource_id,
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


def decode_mail_task(request: Mapping[str, Any]) -> MailTaskInput:
    config = exact_mapping(request.get("config"), "config")
    mode = required_choice(config, "mode", {"fixture", "live"}, "config.mode")
    phase = required_choice(config, "phase", {"snapshot", "poll"}, "config.phase")
    common = {
        "mode",
        "phase",
        "identityRef",
        "purpose",
        "snapshotResourceId",
        "messageSource",
        "address",
        "site",
    }
    phase_fields = set() if phase == "snapshot" else {"snapshot", "claimedMessageIds"}
    mode_fields = {"fixture"} if mode == "fixture" else {"api", "imap", "pop3"}
    if set(config) - common - phase_fields - mode_fields:
        raise MailInputError("config")
    required = common | ({"snapshot"} if phase == "poll" else set())
    if not required.issubset(config):
        raise MailInputError("config")

    identity_ref = required_identifier(config, "identityRef", "identityRef")
    purpose = required_choice(config, "purpose", MAIL_PURPOSES, "purpose")
    snapshot_resource_id = required_identifier(
        config, "snapshotResourceId", "snapshotResourceId"
    )
    message_source = required_choice(
        config,
        "messageSource",
        {"mail-api", "imap", "pop3"},
        "messageSource",
    )
    address_config = exact_mapping(config.get("address"), "address")
    if set(address_config) - {"resourceId", "addressSecret", "authSecret"} or not {
        "resourceId",
        "addressSecret",
    }.issubset(address_config):
        raise MailInputError("address")
    mailbox_resource_id = required_identifier(
        address_config, "resourceId", "address.resourceId"
    )
    address_input = required_input_name(
        address_config, "addressSecret", "address.addressSecret"
    )
    auth_input = optional_input_name(address_config, "authSecret", "address.authSecret")
    secrets = exact_mapping(request.get("transientSecrets"), "address")
    address = normalize_text_secret(secrets.get(address_input), "address")
    auth_material = (
        normalize_text_secret(secrets.get(auth_input), "address", allow_empty=True)
        if auth_input
        else ""
    )
    if not valid_address(address):
        raise MailInputError("address")
    if mode == "live" and message_source in {"imap", "pop3"} and not auth_material:
        raise MailInputError("address.authSecret")
    validate_mailbox_lease(request.get("leases"), mailbox_resource_id)
    validate_deadline(request.get("deadline"))

    site_value = exact_mapping(config.get("site"), "site")
    if set(site_value) - {
        "siteId",
        "name",
        "baseURL",
        "senderDomains",
        "subjectTerms",
        "requestedAfter",
        "maxClockSkewSeconds",
    }:
        raise MailInputError("site")
    try:
        site = SiteContext.from_mapping(site_value)
    except (TypeError, ValueError) as exc:
        raise MailInputError("site") from exc

    snapshot = None
    claimed_message_ids: tuple[str, ...] = ()
    if phase == "poll":
        snapshot = decode_snapshot(
            config.get("snapshot"),
            resource_id=snapshot_resource_id,
            mailbox_resource_id=mailbox_resource_id,
            identity_ref=identity_ref,
            purpose=purpose,
        )
        claimed_message_ids = bounded_message_ids(
            config.get("claimedMessageIds", []),
            maximum=MAX_CLAIMED_MESSAGES,
            field="claimedMessageIds",
        )

    fixture = None
    live_transport = None
    if mode == "fixture":
        if message_source != "mail-api":
            raise LiveMailTransportUnavailable
        fixture = exact_mapping(config.get("fixture"), "fixture")
        if set(fixture) != {"apiMapping", "messages"}:
            raise MailInputError("fixture")
        messages = fixture.get("messages")
        if (
            not isinstance(messages, list)
            or len(messages) > MAX_SNAPSHOT_MESSAGES
            or not all(isinstance(message, Mapping) for message in messages)
        ):
            raise MailInputError("fixture")
        if not isinstance(fixture.get("apiMapping"), Mapping):
            raise MailInputError("fixture")
    else:
        transport_field = {
            "mail-api": "api",
            "imap": "imap",
            "pop3": "pop3",
        }[message_source]
        if transport_field not in config:
            raise MailInputError("messageSource")
        if any(
            field in config and field != transport_field
            for field in ("api", "imap", "pop3")
        ):
            raise MailInputError("messageSource")
        live_transport = exact_mapping(config.get(transport_field), transport_field)

    return MailTaskInput(
        mode=mode,
        phase=phase,
        identity_ref=identity_ref,
        purpose=purpose,
        snapshot_resource_id=snapshot_resource_id,
        message_source=message_source,
        mailbox_resource_id=mailbox_resource_id,
        address=address,
        auth_material=auth_material,
        site=site,
        fixture=fixture,
        live_transport=live_transport,
        snapshot=snapshot,
        claimed_message_ids=claimed_message_ids,
    )


def mail_provider(
    task: MailTaskInput,
    claims: ClaimRegistry,
    cancel: threading.Event,
) -> MailProvider:
    if task.mode == "live" and task.message_source == "mail-api":
        if task.live_transport is None:
            raise MailInputError("api")
        mapping = ApiMapping.from_live_mapping(task.live_transport)
        return ApiMailProvider(
            CurlCffiTransport(),
            mapping,
            claims=claims,
            cancelled=cancel.is_set,
        )
    if task.mode == "live" and task.message_source == "imap":
        if task.live_transport is None:
            raise MailInputError("imap")
        return ImapMailProvider(
            StdlibImapTransport(
                ImapConfig.from_live_mapping(task.live_transport),
                cancelled=cancel.is_set,
            ),
            claims=claims,
            cancelled=cancel.is_set,
        )
    if task.mode == "live" and task.message_source == "pop3":
        if task.live_transport is None:
            raise MailInputError("pop3")
        return Pop3MailProvider(
            StdlibPop3Transport(
                Pop3Config.from_live_mapping(task.live_transport),
                cancelled=cancel.is_set,
            ),
            claims=claims,
            cancelled=cancel.is_set,
        )
    if task.mode != "fixture" or task.fixture is None:
        raise LiveMailTransportUnavailable
    messages = task.fixture["messages"]
    mapping = task.fixture["apiMapping"]
    assert isinstance(messages, list) and isinstance(mapping, Mapping)
    return ApiMailProvider(
        FixtureApiTransport(messages),
        ApiMapping.from_mapping(mapping),
        claims=claims,
        cancelled=cancel.is_set,
    )


def snapshot_succeeded(
    request: Mapping[str, Any],
    task: MailTaskInput,
    snapshot: MailSnapshot,
) -> dict[str, Any]:
    message_ids = list(
        bounded_message_ids(
            sorted(snapshot.message_ids),
            maximum=MAX_SNAPSHOT_MESSAGES,
            field="snapshot.messageIds",
        )
    )
    captured_at = format_datetime(snapshot.captured_at)
    data = {
        "mailboxResourceId": task.mailbox_resource_id,
        "identityRef": task.identity_ref,
        "purpose": task.purpose,
        "messageIds": message_ids,
        "capturedAt": captured_at,
    }
    return {
        "schemaVersion": "v1",
        "jobId": request["jobId"],
        "attemptId": request["attemptId"],
        "status": "succeeded",
        "outputs": [
            {
                "kind": "mail-snapshot",
                "resourceId": task.snapshot_resource_id,
                **data,
            }
        ],
        "resourceUpdates": [
            {
                "resourceType": "mail-snapshot",
                "resourceId": task.snapshot_resource_id,
                "action": "create",
                "state": "captured",
                "data": data,
            }
        ],
        "diagnostics": {
            "summary": "mail snapshot captured",
            "artifactRefs": [],
            "fields": {"messageCount": len(message_ids)},
        },
        "retry": {"recommended": False},
    }


def decode_snapshot(
    value: Any,
    *,
    resource_id: str,
    mailbox_resource_id: str,
    identity_ref: str,
    purpose: str,
) -> BoundSnapshot:
    snapshot = exact_mapping(value, "snapshot")
    if set(snapshot) != {
        "resourceId",
        "mailboxResourceId",
        "identityRef",
        "purpose",
        "messageIds",
        "capturedAt",
    }:
        raise MailInputError("snapshot")
    if (
        snapshot.get("resourceId") != resource_id
        or snapshot.get("mailboxResourceId") != mailbox_resource_id
        or snapshot.get("identityRef") != identity_ref
        or snapshot.get("purpose") != purpose
    ):
        raise MailInputError("snapshot")
    message_ids = bounded_message_ids(
        snapshot.get("messageIds"),
        maximum=MAX_SNAPSHOT_MESSAGES,
        field="snapshot",
    )
    try:
        captured_at = parse_datetime(str(snapshot.get("capturedAt") or ""))
    except (TypeError, ValueError) as exc:
        raise MailInputError("snapshot") from exc
    return BoundSnapshot(
        resource_id=resource_id,
        mailbox_resource_id=mailbox_resource_id,
        identity_ref=identity_ref,
        purpose=purpose,
        message_ids=message_ids,
        captured_at=captured_at,
    )


def validate_mailbox_lease(value: Any, resource_id: str) -> None:
    if not isinstance(value, list) or len(value) != 1:
        raise MailInputError("leases")
    lease = exact_mapping(value[0], "leases")
    if set(lease) - {"leaseId", "resourceType", "resourceId", "expiresAt", "metadata"}:
        raise MailInputError("leases")
    if (
        not SAFE_ID.fullmatch(str(lease.get("leaseId") or ""))
        or lease.get("resourceType") != "mailbox"
        or lease.get("resourceId") != resource_id
    ):
        raise MailInputError("leases")
    try:
        expires_at = parse_datetime(str(lease.get("expiresAt") or ""))
    except (TypeError, ValueError) as exc:
        raise MailInputError("leases") from exc
    if expires_at <= datetime.now(timezone.utc):
        raise MailInputError("leases")


def validate_deadline(value: Any) -> None:
    try:
        deadline = parse_datetime(str(value or ""))
    except (TypeError, ValueError) as exc:
        raise MailInputError("deadline") from exc
    if deadline <= datetime.now(timezone.utc):
        raise MailInputError("deadline")


def exact_mapping(value: Any, field: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping) or not all(isinstance(key, str) for key in value):
        raise MailInputError(field)
    return value


def required_identifier(value: Mapping[str, Any], name: str, field: str) -> str:
    item = value.get(name)
    if not isinstance(item, str) or not SAFE_ID.fullmatch(item):
        raise MailInputError(field)
    return item


def required_input_name(value: Mapping[str, Any], name: str, field: str) -> str:
    item = value.get(name)
    if not isinstance(item, str) or not SAFE_INPUT.fullmatch(item):
        raise MailInputError(field)
    return item


def optional_input_name(value: Mapping[str, Any], name: str, field: str) -> str:
    item = value.get(name, "")
    if not isinstance(item, str) or (item and not SAFE_INPUT.fullmatch(item)):
        raise MailInputError(field)
    return item


def required_choice(
    value: Mapping[str, Any],
    name: str,
    choices: set[str] | frozenset[str],
    field: str,
) -> str:
    item = value.get(name)
    if not isinstance(item, str) or item not in choices:
        raise MailInputError(field)
    return item


def bounded_message_ids(value: Any, *, maximum: int, field: str) -> tuple[str, ...]:
    if not isinstance(value, list) or len(value) > maximum:
        raise MailInputError(field)
    result: list[str] = []
    seen: set[str] = set()
    for item in value:
        if (
            not isinstance(item, str)
            or not item
            or len(item.encode("utf-8")) > MAX_MESSAGE_ID_BYTES
            or any(ord(character) < 0x20 for character in item)
            or item in seen
        ):
            raise MailInputError(field)
        seen.add(item)
        result.append(item)
    return tuple(result)


def valid_address(value: str) -> bool:
    if len(value) > 320 or value.strip() != value or value.count("@") != 1:
        return False
    local, domain = value.rsplit("@", 1)
    return bool(local and domain and "." in domain and not any(character.isspace() for character in value))


def normalize_text_secret(value: Any, field: str, *, allow_empty: bool = False) -> str:
    if not isinstance(value, str) or len(value.encode("utf-8")) > 64 * 1024 or "\x00" in value:
        raise MailInputError(field)
    if value.endswith("\r\n"):
        value = value[:-2]
    elif value.endswith("\n"):
        value = value[:-1]
    if not value and not allow_empty:
        raise MailInputError(field)
    return value


def mail_message_resource_id(mailbox_resource_id: str, message_id: str) -> str:
    digest = sha256(f"{mailbox_resource_id}\x00{message_id}".encode()).hexdigest()
    return f"mail-message-{digest[:32]}"


def format_datetime(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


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
    retryable: bool = False,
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
            "recommended": retryable,
            "category": category,
            **({"delayMs": 1000} if retryable else {}),
            **({"resumeCheckpoint": resume_checkpoint} if resume_checkpoint else {}),
        },
        "error": {
            "category": category,
            "message": summary,
            "retryable": retryable,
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
