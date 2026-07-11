from __future__ import annotations

from typing import Any, Mapping

from ..contracts import (
    AuthSession,
    KeyCandidate,
    KeyRecord,
    PreflightResult,
    ProbeResult,
    RegistrationInput,
    SiteAdapterFailure,
    SiteGroup,
)


class FixtureFamilyAdapter:
    family = ""

    def __init__(self, document: Mapping[str, Any]) -> None:
        self.site_id = str(document.get("siteId") or "")
        responses = document.get("responses")
        if not self.site_id or not isinstance(responses, Mapping):
            raise SiteAdapterFailure("invalid_config", "site family fixture is incomplete")
        self._responses = responses

    def unwrap(self, operation: str) -> Any:
        raise NotImplementedError

    def preflight(self) -> PreflightResult:
        data = require_mapping(self.unwrap("preflight"), "preflight")
        registration_fields = (
            "registration_enabled",
            "registration",
            "registrationAvailable",
            "mailRegValidate",
        )
        available = next((data[name] for name in registration_fields if name in data), None)
        if not isinstance(available, (bool, int)) or available not in {False, True, 0, 1}:
            raise unsupported("preflight registration flag has an unknown shape")
        return PreflightResult(registration_available=bool(available))

    def send_otp(self, address: str, challenge_fields: Mapping[str, str]) -> bool:
        del challenge_fields
        if "@" not in address:
            raise SiteAdapterFailure("invalid_config", "OTP address is invalid")
        self.unwrap("sendOtp")
        return True

    def register(self, registration: RegistrationInput) -> AuthSession:
        if "@" not in registration.address or not registration.account_secret:
            raise SiteAdapterFailure("invalid_config", "registration identity is incomplete")
        return parse_session(self.unwrap("register"), registration.address)

    def login(self, account: str, account_secret: str) -> AuthSession:
        if not account or not account_secret:
            raise SiteAdapterFailure("invalid_config", "login identity is incomplete")
        return parse_session(self.unwrap("login"), account)

    def discover_groups(self, session: AuthSession) -> tuple[SiteGroup, ...]:
        if not session.user_id:
            raise SiteAdapterFailure("invalid_config", "authenticated session is required")
        groups = parse_groups(self.unwrap("groups"))
        if not groups:
            raise unsupported("group response has an unknown shape")
        return groups

    def create_key(
        self,
        session: AuthSession,
        group_id: str,
        options: Mapping[str, Any],
    ) -> KeyRecord:
        if not session.user_id or not group_id:
            raise SiteAdapterFailure("invalid_config", "key creation session and group are required")
        data = require_mapping(self.unwrap("createKey"), "createKey")
        key_id = first_text(data, ("id", "key_id", "keyId"))
        name = first_text(data, ("name",)) or str(options.get("name") or "")
        secret = first_text(data, ("key", "api_key", "apiKey", "token", "value"))
        if not key_id:
            raise unsupported("key creation response has no stable key ID")
        return KeyRecord(key_id=key_id, name=name, group_id=group_id, _secret=secret)

    def reveal_key(self, session: AuthSession, record: KeyRecord) -> KeyCandidate:
        if not session.user_id or not record.key_id:
            raise SiteAdapterFailure("invalid_config", "key reveal session is incomplete")
        secret = record._secret
        if not secret:
            data = require_mapping(self.unwrap("revealKey"), "revealKey")
            secret = first_text(data, ("key", "api_key", "apiKey", "token", "value"))
        if not secret:
            raise unsupported("key reveal response has no key material")
        return KeyCandidate(key_id=record.key_id, group_id=record.group_id, _secret=secret)

    def probes(self, session: AuthSession, candidate: KeyCandidate) -> ProbeResult:
        if not session.user_id or not candidate.key_id:
            raise SiteAdapterFailure("invalid_config", "probe inputs are incomplete")
        data = require_mapping(self.unwrap("probes"), "probes")
        raw_models = data.get("models")
        models = tuple(str(model) for model in raw_models) if isinstance(raw_models, list) else ()
        raw_balance = data.get("balance")
        try:
            balance = float(raw_balance) if raw_balance is not None else None
        except (TypeError, ValueError):
            raise unsupported("probe balance has an unknown shape") from None
        raw_health = data.get("keyHealth")
        key_health = raw_health if isinstance(raw_health, bool) else None
        return ProbeResult(models=models, balance=balance, key_health=key_health)

    def raw_response(self, operation: str) -> Any:
        if operation not in self._responses:
            raise unsupported(f"fixture does not verify {operation}")
        return self._responses[operation]


class SuccessEnvelopeFamily(FixtureFamilyAdapter):
    def unwrap(self, operation: str) -> Any:
        response = self.raw_response(operation)
        if not isinstance(response, Mapping) or not isinstance(response.get("success"), bool):
            raise unsupported(f"{operation} response is not a verified success envelope")
        if response["success"] is not True:
            raise SiteAdapterFailure("fatal", f"{operation} was rejected")
        return response.get("data", {})


class CodeEnvelopeFamily(FixtureFamilyAdapter):
    def unwrap(self, operation: str) -> Any:
        response = self.raw_response(operation)
        if not isinstance(response, Mapping) or "code" not in response:
            raise unsupported(f"{operation} response is not a verified code envelope")
        if str(response.get("code")) not in {"0", "0.0"}:
            raise SiteAdapterFailure("fatal", f"{operation} was rejected")
        return response.get("data", {})


def parse_session(value: Any, fallback_username: str) -> AuthSession:
    data = require_mapping(value, "session")
    user_id = first_text(data, ("id", "user_id", "userId"))
    username = first_text(data, ("username", "email", "account")) or fallback_username
    session_ref = first_text(
        data,
        ("sessionRef", "accessTokenRef", "tokenRef", "session", "access_token"),
    )
    if not user_id:
        raise unsupported("authentication response has no stable user ID")
    return AuthSession(user_id=user_id, username=username, session_ref=session_ref)


def parse_groups(value: Any) -> tuple[SiteGroup, ...]:
    if isinstance(value, Mapping) and isinstance(value.get("groups"), (Mapping, list)):
        return parse_groups(value["groups"])
    groups: list[SiteGroup] = []
    if isinstance(value, Mapping):
        for name, metadata in value.items():
            if not isinstance(metadata, Mapping):
                continue
            group_id = first_text(metadata, ("id", "value", "groupId", "group_id")) or str(name)
            groups.append(group_from_mapping(group_id, str(name), metadata))
    elif isinstance(value, list):
        for metadata in value:
            if not isinstance(metadata, Mapping):
                continue
            group_id = first_text(metadata, ("id", "value", "groupId", "group_id"))
            name = first_text(metadata, ("name", "label", "desc")) or group_id
            if group_id:
                groups.append(group_from_mapping(group_id, name, metadata))
    return tuple(groups)


def group_from_mapping(group_id: str, name: str, metadata: Mapping[str, Any]) -> SiteGroup:
    raw_ratio = metadata.get("ratio", metadata.get("rate_multiplier", 0))
    try:
        ratio = float(raw_ratio or 0)
    except (TypeError, ValueError):
        ratio = 0.0
    return SiteGroup(
        group_id=group_id,
        name=name,
        ratio=ratio,
        platform=str(metadata.get("platform") or ""),
    )


def require_mapping(value: Any, operation: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise unsupported(f"{operation} response data has an unknown shape")
    return value


def first_text(value: Mapping[str, Any], names: tuple[str, ...]) -> str:
    for name in names:
        candidate = value.get(name)
        if candidate not in (None, ""):
            return str(candidate)
    return ""


def unsupported(message: str) -> SiteAdapterFailure:
    return SiteAdapterFailure("unsupported_capability", message)
