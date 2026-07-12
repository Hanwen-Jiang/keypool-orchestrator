from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
import json
import threading
from typing import Any

from ..artifacts import write_secret_artifact
from ..task_result import cancelled, failed, succeeded
from .contracts import ChallengeFailure, ChallengeRequest
from .providers.fixture import load_fixture_providers
from .providers.remote import (
    CurlCffiSolverTransport,
    RemoteChallengeSolution,
    RemoteSolverCancelled,
    RemoteSolverConfig,
    RemoteSolverFailure,
    RemoteSolverProvider,
    SolverTransport,
    SolverTransportError,
)


@dataclass(frozen=True)
class MaterializedSolution:
    challenge_type: str
    token: str = field(default="", repr=False)
    fields: Mapping[str, str] = field(default_factory=dict, repr=False)
    coordinates: tuple[tuple[int, int], ...] = ()


def execute_challenge(
    request: dict[str, Any],
    cancel: threading.Event,
    *,
    transport: SolverTransport | None = None,
) -> dict[str, Any]:
    if cancel.is_set():
        return cancelled(request, "challenge task cancelled")
    config = request.get("config")
    secrets = request.get("transientSecrets")
    if not isinstance(config, Mapping) or not isinstance(secrets, Mapping):
        return failed(request, "invalid_config", "challenge configuration is required", "config")
    try:
        mode = config.get("mode")
        if mode == "fixture":
            solution = solve_fixture_challenge(config, secrets)
            summary = "challenge fixture solved"
        elif mode == "live":
            solution = solve_remote_challenge(
                request,
                config,
                secrets,
                cancel,
                transport=transport,
            )
            summary = "challenge solved"
        else:
            raise ValueError("challenge mode is invalid")
        if cancel.is_set():
            return cancelled(request, "challenge task cancelled")
        return solution_result(request, solution, summary=summary)
    except RemoteSolverCancelled:
        return cancelled(request, "challenge task cancelled")
    except RemoteSolverFailure as exc:
        return failed(
            request,
            exc.category,
            "challenge provider failed",
            "challenge",
            retryable=exc.retryable,
        )
    except ChallengeFailure as exc:
        return failed(
            request,
            exc.category,
            str(exc),
            "challenge",
            resume_checkpoint=exc.resume_checkpoint,
        )
    except ValueError:
        return failed(request, "invalid_config", "challenge input was rejected", "config")
    except Exception:
        return failed(request, "fatal", "challenge task failed", "task")


def solve_fixture_challenge(
    config: Mapping[str, Any],
    secrets: Mapping[str, Any],
) -> MaterializedSolution:
    if set(config) != {"mode", "providerId", "providerFixture", "challenge"}:
        raise ValueError("fixture challenge fields are invalid")
    provider_fixture = config.get("providerFixture")
    challenge_value = config.get("challenge")
    if not isinstance(provider_fixture, Mapping) or not isinstance(challenge_value, Mapping):
        raise ValueError("provider and challenge fixtures are required")
    provider_id = str(config.get("providerId") or "")
    providers = {
        provider.manifest.provider_id: provider
        for provider in load_fixture_providers(provider_fixture)
    }
    provider = providers.get(provider_id)
    if provider is None:
        raise ChallengeFailure(
            "unsupported_capability", f"solver provider {provider_id or '<unset>'} is not verified"
        )
    challenge_type = str(challenge_value.get("type") or "")
    metadata_value = challenge_value.get("metadata")
    metadata = metadata_value if isinstance(metadata_value, Mapping) else {}
    solution = provider.solve(
        ChallengeRequest(
            challenge_type=challenge_type,
            website_url=str(challenge_value.get("websiteURL") or ""),
            site_key=str(challenge_value.get("siteKey") or ""),
            proxy_url=str(challenge_value.get("proxyURL") or ""),
            interactive=bool(challenge_value.get("interactive")),
            metadata=metadata,
        )
    )
    token = ""
    if solution.token_input_name:
        token_value = secrets.get(solution.token_input_name)
        if not isinstance(token_value, str) or not token_value:
            raise ValueError("fixture challenge token input is missing")
        token = token_value
    fields: dict[str, str] = {}
    for field_name, input_name in solution.fields.items():
        value = secrets.get(input_name)
        if not isinstance(value, str) or not value:
            raise ValueError("fixture challenge field input is missing")
        fields[field_name] = value
    return MaterializedSolution(
        challenge_type=solution.challenge_type,
        token=token,
        fields=fields,
        coordinates=solution.coordinates,
    )


def solve_remote_challenge(
    request: Mapping[str, Any],
    config: Mapping[str, Any],
    secrets: Mapping[str, Any],
    cancel: threading.Event,
    *,
    transport: SolverTransport | None,
) -> MaterializedSolution:
    if set(config) != {"mode", "provider", "challenge"}:
        raise ValueError("live challenge fields are invalid")
    provider_value = config.get("provider")
    challenge_value = config.get("challenge")
    if not isinstance(provider_value, Mapping) or not isinstance(challenge_value, Mapping):
        raise ValueError("live challenge provider and shape are required")
    provider_config = RemoteSolverConfig.from_mapping(provider_value)
    token = ""
    if provider_config.token_input:
        token_value = secrets.get(provider_config.token_input)
        if not isinstance(token_value, str) or not token_value:
            raise ValueError("remote solver token input is missing")
        token = token_value
    challenge = decode_live_challenge(challenge_value)
    try:
        selected_transport = transport or CurlCffiSolverTransport()
    except SolverTransportError as exc:
        raise RemoteSolverFailure(
            "transient_network", "provider_unavailable", retryable=True
        ) from exc
    remote_solution: RemoteChallengeSolution = RemoteSolverProvider(
        provider_config, selected_transport
    ).solve(
        challenge,
        token=token,
        deadline_seconds=parse_deadline_seconds(request.get("deadline")),
        cancel=cancel,
    )
    return MaterializedSolution(
        challenge_type=remote_solution.challenge_type,
        token=remote_solution.token,
        fields=dict(remote_solution.fields),
    )


def decode_live_challenge(value: Mapping[str, Any]) -> ChallengeRequest:
    required = {"schemaVersion", "type", "websiteURL", "siteKey"}
    allowed = required | {"metadata"}
    if (
        not all(isinstance(name, str) for name in value)
        or set(value) - allowed
        or not required.issubset(value)
        or value.get("schemaVersion") != "v1"
    ):
        raise ValueError("live challenge shape is invalid")
    challenge_type = value.get("type")
    website_url = value.get("websiteURL")
    site_key = value.get("siteKey")
    metadata_value = value.get("metadata", {})
    if (
        not isinstance(challenge_type, str)
        or not isinstance(website_url, str)
        or not isinstance(site_key, str)
        or not isinstance(metadata_value, Mapping)
        or not all(isinstance(name, str) for name in metadata_value)
    ):
        raise ValueError("live challenge values are invalid")
    return ChallengeRequest(
        challenge_type=challenge_type,
        website_url=website_url,
        site_key=site_key,
        metadata={str(name): item for name, item in metadata_value.items()},
    )


def solution_result(
    request: dict[str, Any],
    solution: MaterializedSolution,
    *,
    summary: str,
) -> dict[str, Any]:
    output: dict[str, Any] = {
        "kind": "challenge-solution",
        "challengeType": solution.challenge_type,
    }
    artifact_refs: list[str] = []
    if solution.token:
        artifact_ref, token_ref = write_secret_artifact(
            str(request.get("runDirectory") or ""), "challenge-solution", solution.token
        )
        output.update({"tokenRef": token_ref, "secretArtifactRef": artifact_ref})
        artifact_refs.append(artifact_ref)
    if solution.fields:
        artifact_ref, fields_ref = write_secret_artifact(
            str(request.get("runDirectory") or ""),
            "challenge-fields",
            json.dumps(dict(solution.fields), sort_keys=True, separators=(",", ":")),
        )
        output.update({"fieldsRef": fields_ref, "fieldsArtifactRef": artifact_ref})
        artifact_refs.append(artifact_ref)
    if solution.coordinates:
        output["coordinates"] = [
            {"x": x, "y": y} for x, y in solution.coordinates
        ]
    return succeeded(
        request,
        outputs=[output],
        summary=summary,
        artifact_refs=artifact_refs,
        fields={"challengeType": solution.challenge_type},
    )


def parse_deadline_seconds(value: Any) -> float:
    if not isinstance(value, str):
        raise ValueError("challenge deadline is invalid")
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError as exc:
        raise ValueError("challenge deadline is invalid") from exc
