from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Protocol


@dataclass(frozen=True)
class EvidenceRecord:
    source: str
    text: str
    sha256: str


@dataclass(frozen=True)
class SiteInspection:
    origins: Mapping[str, str]
    panel_family: str
    registration_available: bool
    auth_methods: tuple[str, ...]
    otp_required: bool
    otp_stage: str
    challenges: tuple[Mapping[str, Any], ...]
    endpoints: Mapping[str, Mapping[str, str]]
    evidence: tuple[EvidenceRecord, ...]
    tool_calls: tuple[str, ...] = ()
    file_paths: tuple[str, ...] = ()
    proposal_verified: bool = False
    advertised_capabilities: tuple[str, ...] = ()


class SiteAdapterFailure(RuntimeError):
    def __init__(self, category: str, message: str, *, checkpoint: str = "") -> None:
        super().__init__(message)
        self.category = category
        self.checkpoint = checkpoint


@dataclass(frozen=True)
class RegistrationInput:
    address: str
    account_secret: str = field(repr=False)
    otp: str = field(default="", repr=False)
    challenge_fields: Mapping[str, str] = field(default_factory=dict, repr=False)


@dataclass(frozen=True)
class PreflightResult:
    registration_available: bool


@dataclass(frozen=True)
class AuthSession:
    user_id: str
    username: str
    session_ref: str = field(default="", repr=False)


@dataclass(frozen=True)
class SiteGroup:
    group_id: str
    name: str
    ratio: float = 0.0
    platform: str = ""


@dataclass(frozen=True)
class KeyRecord:
    key_id: str
    name: str
    group_id: str
    _secret: str = field(default="", repr=False)


@dataclass(frozen=True)
class KeyCandidate:
    key_id: str
    group_id: str
    _secret: str = field(repr=False)

    def reveal(self) -> str:
        return self._secret


@dataclass(frozen=True)
class ProbeResult:
    models: tuple[str, ...]
    balance: float | None
    key_health: bool | None


class SiteFamilyAdapter(Protocol):
    family: str
    site_id: str

    def preflight(self) -> PreflightResult: ...

    def send_otp(self, address: str, challenge_fields: Mapping[str, str]) -> bool: ...

    def register(self, registration: RegistrationInput) -> AuthSession: ...

    def login(self, account: str, account_secret: str) -> AuthSession: ...

    def discover_groups(self, session: AuthSession) -> tuple[SiteGroup, ...]: ...

    def create_key(
        self, session: AuthSession, group_id: str, options: Mapping[str, Any]
    ) -> KeyRecord: ...

    def reveal_key(self, session: AuthSession, record: KeyRecord) -> KeyCandidate: ...

    def probes(self, session: AuthSession, candidate: KeyCandidate) -> ProbeResult: ...
