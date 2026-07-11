from __future__ import annotations

import threading
from typing import Any, Mapping

from ..artifacts import write_secret_artifact
from ..task_result import cancelled, failed, succeeded
from .contracts import RegistrationInput, SiteAdapterFailure
from .discovery import inspect_site
from .families import adapter_from_fixture


def execute_inspection(request: dict[str, Any], cancel: threading.Event) -> dict[str, Any]:
    if cancel.is_set():
        return cancelled(request, "site inspection cancelled")
    config = request.get("config")
    if not isinstance(config, Mapping):
        return failed(request, "invalid_config", "site inspection input is required", "config")
    try:
        inspection = inspect_site(config)
    except ValueError:
        return failed(request, "invalid_config", "site inspection input was rejected", "config")
    evidence = [
        {"source": record.source, "text": record.text, "sha256": record.sha256}
        for record in inspection.evidence
    ]
    projection = {
        "origins": dict(inspection.origins),
        "panelFamily": inspection.panel_family,
        "registrationAvailable": inspection.registration_available,
        "authMethods": list(inspection.auth_methods),
        "otpRequired": inspection.otp_required,
        "otpStage": inspection.otp_stage,
        "challenges": [dict(challenge) for challenge in inspection.challenges],
        "endpoints": {name: dict(endpoint) for name, endpoint in inspection.endpoints.items()},
        "evidence": evidence,
        "toolCalls": list(inspection.tool_calls),
        "filePaths": list(inspection.file_paths),
        "proposalVerified": inspection.proposal_verified,
        "advertisedCapabilities": list(inspection.advertised_capabilities),
    }
    return succeeded(
        request,
        outputs=[{"kind": "site-inspection", "inspection": projection}],
        summary="site fixture inspected",
        fields={"panelFamily": inspection.panel_family},
    )


def execute_family(request: dict[str, Any], cancel: threading.Event) -> dict[str, Any]:
    if cancel.is_set():
        return cancelled(request, "site family task cancelled")
    config = request.get("config")
    secrets = request.get("transientSecrets")
    leases = request.get("leases")
    if not isinstance(config, Mapping) or not isinstance(secrets, Mapping):
        return failed(request, "invalid_config", "site family configuration is required", "config")
    identity = config.get("identity")
    if not isinstance(identity, Mapping):
        return failed(request, "invalid_config", "site identity input is required", "identity")
    resource_id = str(identity.get("resourceId") or "")
    if not matching_mailbox_lease(leases, resource_id):
        return failed(
            request,
            "invalid_config",
            "site family execution requires a matching mailbox lease",
            "leases",
        )
    try:
        fixture = config.get("siteFixture")
        if not isinstance(fixture, Mapping):
            raise ValueError("site fixture is required")
        address = secret_input(secrets, identity, "addressSecret")
        account_secret = secret_input(secrets, identity, "accountSecret")
        otp_required = bool(fixture.get("otpRequired"))
        otp = secret_input(secrets, identity, "otpSecret") if otp_required else ""
        selected_group = str(config.get("selectedGroupId") or "")
        options = config.get("keyOptions")
        if not selected_group or not isinstance(options, Mapping):
            raise ValueError("selected group and key options are required")
        adapter = adapter_from_fixture(fixture)
        preflight = adapter.preflight()
        if not preflight.registration_available:
            raise SiteAdapterFailure("fatal", "site registration is unavailable")
        if otp_required:
            adapter.send_otp(address, challenge_fields={})
        registered = adapter.register(
            RegistrationInput(address=address, account_secret=account_secret, otp=otp)
        )
        session = adapter.login(address, account_secret)
        groups = adapter.discover_groups(session)
        if selected_group not in {group.group_id for group in groups}:
            raise SiteAdapterFailure(
                "stale_remote_config", "selected site group is no longer available"
            )
        record = adapter.create_key(session, selected_group, options)
        candidate = adapter.reveal_key(session, record)
        probes = adapter.probes(session, candidate)
        if cancel.is_set():
            return cancelled(request, "site family task cancelled")
        artifact_ref, secret_ref = write_secret_artifact(
            str(request.get("runDirectory") or ""), "site-key", candidate.reveal()
        )
        output = {
            "kind": "site-key-candidate",
            "siteId": adapter.site_id,
            "family": adapter.family,
            "keyId": candidate.key_id,
            "groupId": candidate.group_id,
            "secretRef": secret_ref,
            "secretArtifactRef": artifact_ref,
            "models": list(probes.models),
            "balance": probes.balance,
            "keyHealth": probes.key_health,
            "sourceUserId": registered.user_id,
        }
        return succeeded(
            request,
            outputs=[output],
            summary="site family fixture completed",
            artifact_refs=[artifact_ref],
            fields={"family": adapter.family, "groupId": candidate.group_id},
        )
    except SiteAdapterFailure as exc:
        return failed(
            request,
            exc.category,
            str(exc),
            "siteFixture",
            resume_checkpoint=exc.checkpoint,
        )
    except ValueError:
        return failed(request, "invalid_config", "site family input was rejected", "config")
    except Exception:
        return failed(request, "fatal", "site family task failed", "task")


def matching_mailbox_lease(leases: Any, resource_id: str) -> bool:
    return bool(
        resource_id
        and isinstance(leases, list)
        and any(
            isinstance(lease, Mapping)
            and lease.get("resourceType") == "mailbox"
            and lease.get("resourceId") == resource_id
            for lease in leases
        )
    )


def secret_input(
    secrets: Mapping[str, Any], identity: Mapping[str, Any], field: str
) -> str:
    input_name = str(identity.get(field) or "")
    value = secrets.get(input_name)
    if not isinstance(value, str) or not value:
        raise ValueError(f"transient input {field} is required")
    return value
