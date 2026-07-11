from __future__ import annotations

import json
import threading
from typing import Any, Mapping

from ..artifacts import write_secret_artifact
from ..task_result import cancelled, failed, succeeded
from .contracts import ChallengeFailure, ChallengeRequest
from .providers.fixture import load_fixture_providers


def execute_challenge(request: dict[str, Any], cancel: threading.Event) -> dict[str, Any]:
    if cancel.is_set():
        return cancelled(request, "challenge task cancelled")
    config = request.get("config")
    secrets = request.get("transientSecrets")
    if not isinstance(config, Mapping) or not isinstance(secrets, Mapping):
        return failed(request, "invalid_config", "challenge configuration is required", "config")
    try:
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
        if cancel.is_set():
            return cancelled(request, "challenge task cancelled")
        output: dict[str, Any] = {
            "kind": "challenge-solution",
            "challengeType": solution.challenge_type,
        }
        artifact_refs: list[str] = []
        if solution.token_input_name:
            token = secrets.get(solution.token_input_name)
            if not isinstance(token, str) or not token:
                raise ValueError("fixture challenge token input is missing")
            artifact_ref, token_ref = write_secret_artifact(
                str(request.get("runDirectory") or ""), "challenge-solution", token
            )
            output.update({"tokenRef": token_ref, "secretArtifactRef": artifact_ref})
            artifact_refs.append(artifact_ref)
        if solution.fields:
            resolved_fields: dict[str, str] = {}
            for field_name, input_name in solution.fields.items():
                value = secrets.get(input_name)
                if not isinstance(value, str) or not value:
                    raise ValueError("fixture challenge field input is missing")
                resolved_fields[field_name] = value
            artifact_ref, fields_ref = write_secret_artifact(
                str(request.get("runDirectory") or ""),
                "challenge-fields",
                json.dumps(resolved_fields, sort_keys=True, separators=(",", ":")),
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
            summary="challenge fixture solved",
            artifact_refs=artifact_refs,
            fields={"challengeType": solution.challenge_type},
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
