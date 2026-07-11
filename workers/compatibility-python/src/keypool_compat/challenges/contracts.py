from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Protocol


SUPPORTED_CHALLENGE_TYPES = frozenset(
    {
        "turnstile",
        "hcaptcha",
        "funcaptcha",
        "tencent",
        "gocaptcha-coordinates",
        "slide",
        "custom",
    }
)


class ChallengeFailure(RuntimeError):
    def __init__(self, category: str, message: str, *, resume_checkpoint: str = "") -> None:
        super().__init__(message)
        self.category = category
        self.resume_checkpoint = resume_checkpoint


@dataclass(frozen=True)
class ChallengeRequest:
    challenge_type: str
    website_url: str
    site_key: str = ""
    proxy_url: str = field(default="", repr=False)
    interactive: bool = False
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.challenge_type not in SUPPORTED_CHALLENGE_TYPES:
            raise ValueError("challenge type is invalid")
        if not self.website_url:
            raise ValueError("challenge website URL is required")


@dataclass(frozen=True)
class ChallengeSolution:
    challenge_type: str
    token_input_name: str = ""
    fields: Mapping[str, str] = field(default_factory=dict)
    coordinates: tuple[tuple[int, int], ...] = ()


@dataclass(frozen=True)
class SolverTaskCall:
    task: Mapping[str, Any]
    proxies: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class SolverManifest:
    provider_id: str
    capabilities: tuple[str, ...]
    fixture_verified: bool


class SolverProvider(Protocol):
    manifest: SolverManifest
    token_ref: str | None

    def solve(self, request: ChallengeRequest) -> ChallengeSolution: ...
