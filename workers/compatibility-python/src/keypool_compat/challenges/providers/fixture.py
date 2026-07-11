from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from ..contracts import (
    ChallengeFailure,
    ChallengeRequest,
    ChallengeSolution,
    SolverManifest,
    SUPPORTED_CHALLENGE_TYPES,
)


@dataclass(frozen=True)
class CapabilityFixture:
    create: Mapping[str, Any]
    poll: Mapping[str, Any]
    cancel: Mapping[str, Any]

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> CapabilityFixture | None:
        create = value.get("create")
        poll = value.get("poll")
        cancel = value.get("cancel")
        if (
            not isinstance(create, Mapping)
            or not isinstance(poll, Mapping)
            or not isinstance(cancel, Mapping)
        ):
            return None
        if create.get("status") != "accepted":
            return None
        if poll.get("status") != "ready":
            return None
        if cancel.get("status") != "cancelled":
            return None
        task_id = create.get("taskId")
        if isinstance(task_id, bool) or not isinstance(task_id, (str, int)) or not str(task_id):
            return None
        token_input = poll.get("tokenInputName")
        raw_fields = poll.get("fields")
        raw_coordinates = poll.get("coordinates")
        has_token = isinstance(token_input, str) and bool(token_input)
        has_fields = bool(raw_fields) and isinstance(raw_fields, Mapping) and all(
            isinstance(name, str)
            and bool(name)
            and isinstance(input_name, str)
            and bool(input_name)
            for name, input_name in raw_fields.items()
        )
        has_coordinates = bool(raw_coordinates) and isinstance(raw_coordinates, list) and all(
            isinstance(point, Mapping)
            and isinstance(point.get("x"), (int, float))
            and not isinstance(point.get("x"), bool)
            and isinstance(point.get("y"), (int, float))
            and not isinstance(point.get("y"), bool)
            for point in raw_coordinates
        )
        if not (has_token or has_fields or has_coordinates):
            return None
        return cls(create=create, poll=poll, cancel=cancel)


class FixtureSolverProvider:
    def __init__(
        self,
        provider_id: str,
        fixtures: Mapping[str, CapabilityFixture],
        *,
        token_ref: str | None = None,
    ) -> None:
        self._fixtures = dict(fixtures)
        self.token_ref = token_ref
        self.manifest = SolverManifest(
            provider_id=provider_id,
            capabilities=tuple(fixtures),
            fixture_verified=bool(fixtures),
        )

    def solve(self, request: ChallengeRequest) -> ChallengeSolution:
        if request.interactive:
            raise ChallengeFailure(
                "manual_required",
                f"{request.challenge_type} requires interactive completion",
                resume_checkpoint=f"challenge.{request.challenge_type}",
            )
        fixture = self._fixtures.get(request.challenge_type)
        if fixture is None:
            raise ChallengeFailure(
                "unsupported_capability",
                f"provider does not verify {request.challenge_type}",
            )
        poll = fixture.poll
        raw_fields = poll.get("fields")
        fields = (
            {str(key): str(value) for key, value in raw_fields.items()}
            if isinstance(raw_fields, Mapping)
            else {}
        )
        raw_coordinates = poll.get("coordinates")
        coordinates: list[tuple[int, int]] = []
        if isinstance(raw_coordinates, list):
            for point in raw_coordinates:
                if isinstance(point, Mapping):
                    coordinates.append((int(point.get("x", 0)), int(point.get("y", 0))))
        return ChallengeSolution(
            challenge_type=request.challenge_type,
            token_input_name=str(poll.get("tokenInputName") or ""),
            fields=fields,
            coordinates=tuple(coordinates),
        )


def load_fixture_providers(document: Mapping[str, Any]) -> list[FixtureSolverProvider]:
    raw_providers = document.get("providers")
    if not isinstance(raw_providers, list):
        raise ValueError("solver provider fixture list is required")
    providers: list[FixtureSolverProvider] = []
    for raw_provider in raw_providers:
        if not isinstance(raw_provider, Mapping):
            continue
        provider_id = str(raw_provider.get("providerId") or "")
        raw_capabilities = raw_provider.get("capabilities")
        if not provider_id or not isinstance(raw_capabilities, Mapping):
            continue
        fixtures: dict[str, CapabilityFixture] = {}
        for challenge_type, raw_fixture in raw_capabilities.items():
            challenge_name = str(challenge_type)
            if challenge_name not in SUPPORTED_CHALLENGE_TYPES or not isinstance(
                raw_fixture, Mapping
            ):
                continue
            fixture = CapabilityFixture.from_mapping(raw_fixture)
            if fixture is not None:
                fixtures[challenge_name] = fixture
        raw_token_ref = raw_provider.get("tokenRef")
        providers.append(
            FixtureSolverProvider(
                provider_id,
                fixtures,
                token_ref=str(raw_token_ref) if raw_token_ref else None,
            )
        )
    return providers
