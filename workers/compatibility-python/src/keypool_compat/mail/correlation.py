from __future__ import annotations

from datetime import datetime, timedelta, timezone
from email import policy
from email.parser import BytesParser
from email.utils import getaddresses, parsedate_to_datetime
import html
import re
import threading
import time
from typing import Callable, Iterable

from .contracts import (
    AddressRef,
    MailMessage,
    MailSnapshot,
    MailCancelledError,
    MailTimeoutError,
    MailboxLease,
    OTPCode,
    RawMail,
    SiteContext,
    TransientValueRef,
    normalize_domain,
    normalize_text,
)


SHARED_SENDER_DOMAINS = frozenset(
    {"gmail.com", "googlemail.com", "outlook.com", "hotmail.com", "qq.com", "foxmail.com"}
)
OTP_PATTERNS = (
    re.compile(
        r"(?:verification\s+code|your\s+(?:verification\s+)?code|the\s+code|code)"
        r"\s*(?:is)?\s*[:\uff1a]?\s*([A-Za-z0-9]{4,8})\b",
        re.IGNORECASE,
    ),
    re.compile(r"\u9a8c\u8bc1\u7801\s*(?:\u4e3a|\u662f)\s*[:\uff1a]?\s*([A-Za-z0-9]{4,8})\b"),
)
OTP_BLACKLIST = frozenset({"000000", "111111", "123456", "888888", "verify"})


class ClaimRegistry:
    def __init__(self, claimed: Iterable[tuple[str, str]] = ()) -> None:
        self._claimed = set(claimed)
        self._lock = threading.Lock()

    def claim(self, resource_id: str, message_id: str) -> bool:
        key = (resource_id, message_id)
        with self._lock:
            if key in self._claimed:
                return False
            self._claimed.add(key)
            return True


class CorrelatingMailProvider:
    def __init__(
        self,
        *,
        claims: ClaimRegistry | None = None,
        now: Callable[[], datetime] | None = None,
        sleep: Callable[[float], None] = time.sleep,
        poll_interval_seconds: float = 0.05,
        resend: Callable[[], None] | None = None,
        resend_after_seconds: tuple[float, ...] = (),
        cancelled: Callable[[], bool] | None = None,
    ) -> None:
        self._claims = claims or ClaimRegistry()
        self._now = now or (lambda: datetime.now(timezone.utc))
        self._sleep = sleep
        self._poll_interval_seconds = poll_interval_seconds
        self._resend = resend
        self._resend_after_seconds = tuple(
            sorted(value for value in resend_after_seconds if value > 0)
        )
        self._cancelled = cancelled or (lambda: False)

    def acquire(self, address_ref: AddressRef) -> MailboxLease:
        return MailboxLease(resource_id=address_ref.resource_id, address_ref=address_ref)

    def snapshot(self, lease: MailboxLease, site: SiteContext) -> MailSnapshot:
        del site
        return MailSnapshot(
            message_ids=frozenset(message.message_id for message in self._messages(lease)),
            captured_at=self._now(),
        )

    def poll(
        self,
        lease: MailboxLease,
        snapshot: MailSnapshot,
        site: SiteContext,
        *,
        deadline: datetime,
    ) -> OTPCode:
        deadline = deadline.astimezone(timezone.utc)
        started_at = self._now().astimezone(timezone.utc)
        next_resend = 0
        while True:
            if self._cancelled():
                raise MailCancelledError("mail polling was cancelled")
            for message in sorted(
                self._messages(lease), key=lambda item: item.received_at, reverse=True
            ):
                if message.message_id in snapshot.message_ids:
                    continue
                value = correlated_otp(message, lease.address_ref.address, site)
                if value is None:
                    continue
                if not self._claims.claim(lease.resource_id, message.message_id):
                    continue
                return OTPCode(
                    message_id=message.message_id,
                    value_ref=TransientValueRef(
                        name=f"otp.{lease.resource_id}.{message.message_id}"
                    ),
                    received_at=message.received_at,
                    _value=value,
                )
            now = self._now().astimezone(timezone.utc)
            if now >= deadline:
                raise MailTimeoutError("mail polling deadline expired")
            if (
                self._resend is not None
                and next_resend < len(self._resend_after_seconds)
                and (now - started_at).total_seconds()
                >= self._resend_after_seconds[next_resend]
            ):
                self._resend()
                next_resend += 1
                continue
            remaining = max(0.0, (deadline - now).total_seconds())
            self._sleep(min(self._poll_interval_seconds, remaining))

    def _messages(self, lease: MailboxLease) -> list[MailMessage]:
        raise NotImplementedError


def parse_raw_mail(raw: RawMail) -> MailMessage:
    message = BytesParser(policy=policy.default).parsebytes(raw.content)
    text_parts: list[str] = []
    html_parts: list[str] = []
    for part in message.walk() if message.is_multipart() else (message,):
        if part.get_content_maintype() == "multipart":
            continue
        try:
            content = part.get_content()
        except Exception:
            continue
        if not isinstance(content, str):
            continue
        if part.get_content_type() == "text/html":
            html_parts.append(content)
        elif part.get_content_type() == "text/plain":
            text_parts.append(content)
    received_at = parse_message_date(str(message.get("date") or ""))
    return MailMessage(
        message_id=raw.message_id,
        sender=str(message.get("from") or ""),
        subject=str(message.get("subject") or ""),
        text_body="\n".join(text_parts),
        html_body="\n".join(html_parts),
        received_at=received_at,
    )


def parse_message_date(value: str) -> datetime:
    parsed = parsedate_to_datetime(value)
    if parsed is None:
        raise ValueError("mail message has no usable timestamp")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def correlated_otp(message: MailMessage, address: str, site: SiteContext) -> str | None:
    if message.received_at < site.requested_after - timedelta(
        seconds=site.max_clock_skew_seconds
    ):
        return None
    sender_domains = domains_from_sender(message.sender)
    if site.sender_domains and not any(
        domain == allowed or domain.endswith(f".{allowed}")
        for domain in sender_domains
        for allowed in site.sender_domains
    ):
        return None
    subject = normalize_text(message.subject)
    body = normalize_text(f"{message.text_body} {strip_html(message.html_body)}")
    if site.subject_terms:
        shared_sender = bool(sender_domains & SHARED_SENDER_DOMAINS)
        haystack = subject if shared_sender else f"{subject} {body}"
        if not any(term in haystack for term in site.subject_terms):
            return None
    return extract_otp(message.subject, message.text_body, message.html_body, address)


def extract_otp(subject: str, text_body: str, html_body: str, address: str = "") -> str | None:
    text = f"{subject}\n{text_body}\n{strip_html(html_body)}"
    local_part = address.partition("@")[0].lower()
    blacklist = set(OTP_BLACKLIST)
    if local_part.isdigit():
        blacklist.update(local_part[:length] for length in range(4, min(10, len(local_part)) + 1))
    for pattern in OTP_PATTERNS:
        for match in pattern.finditer(text):
            value = match.group(1)
            if value.lower() not in blacklist and any(character.isdigit() for character in value):
                return value
    return None


def domains_from_sender(sender: str) -> set[str]:
    domains: set[str] = set()
    for _display_name, address in getaddresses([sender]):
        if "@" in address:
            domains.add(normalize_domain(address.rsplit("@", 1)[-1]))
    return domains


def strip_html(value: str) -> str:
    without_blocks = re.sub(
        r"<(?:style|script)[^>]*>.*?</(?:style|script)>", " ", value, flags=re.I | re.S
    )
    return html.unescape(re.sub(r"<[^>]+>", " ", without_blocks))
