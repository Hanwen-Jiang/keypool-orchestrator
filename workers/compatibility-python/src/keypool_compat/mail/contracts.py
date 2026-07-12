from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Literal, Mapping, Protocol


def parse_datetime(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


@dataclass(frozen=True)
class AddressRef:
    resource_id: str
    address: str = field(repr=False)
    auth_material: str = field(default="", repr=False)

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> AddressRef:
        resource_id = str(value.get("resourceId") or "")
        address = str(value.get("address") or "")
        if not resource_id or "@" not in address:
            raise ValueError("mail address reference is invalid")
        return cls(resource_id=resource_id, address=address)


@dataclass(frozen=True)
class SiteContext:
    site_id: str
    name: str
    base_url: str
    sender_domains: frozenset[str]
    subject_terms: tuple[str, ...]
    requested_after: datetime
    max_clock_skew_seconds: float = 120.0

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> SiteContext:
        site_id = str(value.get("siteId") or "")
        name = str(value.get("name") or "")
        base_url = str(value.get("baseURL") or "")
        requested_after = parse_datetime(str(value.get("requestedAfter") or ""))
        sender_domains = frozenset(
            normalize_domain(str(item)) for item in value.get("senderDomains", []) if str(item)
        )
        subject_terms = tuple(
            normalize_text(str(item)) for item in value.get("subjectTerms", []) if str(item)
        )
        if not site_id or not name or not base_url:
            raise ValueError("mail site context is incomplete")
        max_clock_skew = value.get("maxClockSkewSeconds", 120.0)
        if (
            isinstance(max_clock_skew, bool)
            or not isinstance(max_clock_skew, (int, float))
            or not 0 <= float(max_clock_skew) <= 600
        ):
            raise ValueError("mail site clock skew is invalid")
        return cls(
            site_id=site_id,
            name=name,
            base_url=base_url,
            sender_domains=sender_domains,
            subject_terms=subject_terms,
            requested_after=requested_after,
            max_clock_skew_seconds=float(max_clock_skew),
        )


@dataclass(frozen=True)
class MailboxLease:
    resource_id: str
    address_ref: AddressRef = field(repr=False)


@dataclass(frozen=True)
class RawMail:
    message_id: str
    content: bytes = field(repr=False)


@dataclass(frozen=True)
class MailMessage:
    message_id: str
    sender: str
    subject: str
    text_body: str
    html_body: str
    received_at: datetime


@dataclass(frozen=True)
class MailSnapshot:
    message_ids: frozenset[str]
    captured_at: datetime


@dataclass(frozen=True)
class TransientValueRef:
    name: str
    scheme: Literal["transient"] = "transient"


@dataclass(frozen=True)
class OTPCode:
    message_id: str
    value_ref: TransientValueRef
    received_at: datetime
    _value: str = field(repr=False)

    def reveal(self) -> str:
        return self._value


class MailTimeoutError(TimeoutError):
    code = "mail_poll_timeout"


class MailCancelledError(RuntimeError):
    code = "mail_poll_cancelled"


class MailTransportError(RuntimeError):
    def __init__(self) -> None:
        super().__init__("mail transport failed")


class MailRemoteShapeError(RuntimeError):
    def __init__(self) -> None:
        super().__init__("mail response shape changed")


class MailProvider(Protocol):
    def acquire(self, address_ref: AddressRef) -> MailboxLease: ...

    def snapshot(self, lease: MailboxLease, site: SiteContext) -> MailSnapshot: ...

    def poll(
        self,
        lease: MailboxLease,
        snapshot: MailSnapshot,
        site: SiteContext,
        *,
        deadline: datetime,
    ) -> OTPCode: ...


def normalize_domain(value: str) -> str:
    normalized = value.strip().lower().removeprefix("@").removeprefix("www.")
    return normalized.rstrip(".")


def normalize_text(value: str) -> str:
    return " ".join(value.lower().split())
