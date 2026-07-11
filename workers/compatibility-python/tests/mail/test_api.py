from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from keypool_compat.mail.api import ApiMailProvider, ApiMapping, CurlCffiTransport
from keypool_compat.mail.contracts import (
    AddressRef,
    MailCancelledError,
    MailTimeoutError,
    SiteContext,
)


FIXTURE_OTP_VALUE = "F1X2T3"


MAPPING = ApiMapping.from_mapping(
    {
        "method": "POST",
        "url": "https://mail-api.invalid/messages",
        "headers": {"Accept": "application/json"},
        "requestBody": {"address": "{address}"},
        "itemsPath": "data.messages",
        "nextCursorPath": "data.next_cursor",
        "cursorRequestField": "cursor",
        "fields": {
            "messageId": "id",
            "sender": "from",
            "subject": "subject",
            "textBody": "text",
            "htmlBody": "html",
            "receivedAt": "received_at",
        },
    }
)


class FakeClock:
    def __init__(self) -> None:
        self.value = datetime(2026, 7, 11, 23, 0, tzinfo=timezone.utc)

    def now(self) -> datetime:
        return self.value

    def sleep(self, seconds: float) -> None:
        self.value += timedelta(seconds=seconds)


class PaginatedTransport:
    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []

    def request(self, **request: Any) -> dict[str, Any]:
        self.requests.append(request)
        cursor = request["json"].get("cursor", "")
        if not cursor:
            return {
                "data": {
                    "messages": [api_message("message-one", "F1R2S3")],
                    "next_cursor": "page-two",
                }
            }
        return {
            "data": {
                "messages": [api_message("message-two", "F2S3T4")],
                "next_cursor": "",
            }
        }


class MutableTransport:
    def __init__(self) -> None:
        self.messages: list[dict[str, Any]] = []

    def request(self, **_request: Any) -> dict[str, Any]:
        return {"data": {"messages": self.messages, "next_cursor": ""}}


class FakeResponse:
    def json(self) -> dict[str, Any]:
        return {"success": True, "data": {"messages": []}}


class FakeCurlSession:
    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []

    def request(self, **request: Any) -> FakeResponse:
        self.requests.append(request)
        return FakeResponse()


def api_message(message_id: str, value: str) -> dict[str, str]:
    return {
        "id": message_id,
        "from": "Alpha Fixture <robot@notify.invalid>",
        "subject": "Alpha Fixture verification",
        "text": f"Your verification code is: {value} FIXTURE",
        "html": "",
        "received_at": "2026-07-11T23:00:10Z",
    }


def context() -> SiteContext:
    return SiteContext.from_mapping(
        {
            "siteId": "alpha-fixture",
            "name": "Alpha Fixture",
            "baseURL": "https://alpha.invalid",
            "senderDomains": ["notify.invalid"],
            "subjectTerms": ["alpha fixture"],
            "requestedAfter": "2026-07-11T23:00:00Z",
        }
    )


def address_ref() -> AddressRef:
    return AddressRef.from_mapping(
        {"resourceId": "mailbox-fixture", "address": "fixture.user@recipient.invalid"}
    )


def test_api_mapping_follows_cursor_pagination() -> None:
    transport = PaginatedTransport()
    provider = ApiMailProvider(transport, MAPPING)
    lease = provider.acquire(address_ref())

    snapshot = provider.snapshot(lease, context())

    assert snapshot.message_ids == frozenset({"message-one", "message-two"})
    assert [request["json"].get("cursor", "") for request in transport.requests] == [
        "",
        "page-two",
    ]


def test_curl_cffi_transport_is_lazy_and_forwards_declarative_request() -> None:
    session = FakeCurlSession()
    transport = CurlCffiTransport(session=session, impersonate="chrome131")

    response = transport.request(
        method="POST",
        url="https://mail-api.invalid/messages",
        headers={"Accept": "application/json"},
        json={"address": "fixture.user@recipient.invalid"},
        timeout=12.0,
    )

    assert response["success"] is True
    assert session.requests == [
        {
            "method": "POST",
            "url": "https://mail-api.invalid/messages",
            "headers": {"Accept": "application/json"},
            "json": {"address": "fixture.user@recipient.invalid"},
            "timeout": 12.0,
            "impersonate": "chrome131",
        }
    ]


def test_poll_resends_once_then_returns_new_message() -> None:
    clock = FakeClock()
    transport = MutableTransport()
    resend_calls: list[str] = []

    def resend() -> None:
        resend_calls.append("resend")
        transport.messages = [api_message("message-new", FIXTURE_OTP_VALUE)]

    provider = ApiMailProvider(
        transport,
        MAPPING,
        now=clock.now,
        sleep=clock.sleep,
        poll_interval_seconds=1,
        resend=resend,
        resend_after_seconds=(2,),
    )
    lease = provider.acquire(address_ref())
    snapshot = provider.snapshot(lease, context())

    code = provider.poll(lease, snapshot, context(), deadline=clock.now() + timedelta(seconds=5))

    assert code.reveal() == FIXTURE_OTP_VALUE
    assert resend_calls == ["resend"]


def test_poll_timeout_and_cancellation_are_distinct() -> None:
    timeout_clock = FakeClock()
    timeout_provider = ApiMailProvider(
        MutableTransport(),
        MAPPING,
        now=timeout_clock.now,
        sleep=timeout_clock.sleep,
        poll_interval_seconds=1,
    )
    timeout_lease = timeout_provider.acquire(address_ref())
    timeout_snapshot = timeout_provider.snapshot(timeout_lease, context())
    with pytest.raises(MailTimeoutError):
        timeout_provider.poll(
            timeout_lease,
            timeout_snapshot,
            context(),
            deadline=timeout_clock.now() + timedelta(seconds=2),
        )

    cancel_clock = FakeClock()
    cancel_checks = 0

    def cancelled() -> bool:
        nonlocal cancel_checks
        cancel_checks += 1
        return cancel_checks > 1

    cancel_provider = ApiMailProvider(
        MutableTransport(),
        MAPPING,
        now=cancel_clock.now,
        sleep=cancel_clock.sleep,
        cancelled=cancelled,
    )
    cancel_lease = cancel_provider.acquire(address_ref())
    cancel_snapshot = cancel_provider.snapshot(cancel_lease, context())
    with pytest.raises(MailCancelledError):
        cancel_provider.poll(
            cancel_lease,
            cancel_snapshot,
            context(),
            deadline=cancel_clock.now() + timedelta(seconds=5),
        )
