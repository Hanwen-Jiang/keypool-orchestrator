from __future__ import annotations

from datetime import datetime, timedelta, timezone
from copy import deepcopy
import json
from typing import Any

import pytest

from keypool_compat.mail.api import (
    ApiMailProvider,
    ApiMapping,
    CurlCffiTransport,
    MailRemoteShapeError,
    MailTransportError,
)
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
    def __init__(self, payload: Any, *, status_code: int = 200) -> None:
        self.status_code = status_code
        self.content = json.dumps(payload).encode()


class FakeCurlSession:
    def __init__(self, response: FakeResponse | None = None) -> None:
        self.requests: list[dict[str, Any]] = []
        self.response = response or FakeResponse(
            {"success": True, "data": {"messages": []}}
        )

    def request(self, **request: Any) -> FakeResponse:
        self.requests.append(request)
        return self.response


def live_mapping(**updates: Any) -> dict[str, Any]:
    value: dict[str, Any] = {
        "method": "POST",
        "url": "https://mail-api.invalid/messages",
        "allowInsecureHTTP": False,
        "headers": {
            "Accept": "application/json",
            "X-Fixture-Auth": "Token {auth}",
        },
        "requestBody": {"recipient": "{address}"},
        "itemsPath": "data.messages",
        "nextCursorPath": "data.next_cursor",
        "cursorRequestField": "cursor",
        "timeoutMs": 12000,
        "pollIntervalMs": 500,
        "maxPages": 3,
        "maxResponseBytes": 65536,
        "maxMessages": 50,
        "successStatusCodes": [200],
        "fields": {
            "messageId": "id",
            "sender": "from",
            "subject": "subject",
            "textBody": "text",
            "htmlBody": "html",
            "receivedAt": "received_at",
        },
    }
    value.update(updates)
    return value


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
        max_response_bytes=65536,
        success_status_codes=(200,),
    )

    assert response["success"] is True
    assert session.requests == [
        {
            "method": "POST",
            "url": "https://mail-api.invalid/messages",
            "headers": {"Accept": "application/json"},
            "json": {"address": "fixture.user@recipient.invalid"},
            "timeout": 12.0,
            "allow_redirects": False,
            "impersonate": "chrome131",
        }
    ]


def test_live_mapping_renders_only_declared_address_and_auth_placeholders() -> None:
    transport = PaginatedTransport()
    mapping = ApiMapping.from_live_mapping(live_mapping())
    provider = ApiMailProvider(transport, mapping)
    lease = provider.acquire(
        AddressRef(
            resource_id="mailbox-fixture",
            address="fixture.user@recipient.invalid",
            auth_material="FIXTURE_API_AUTH",
        )
    )

    snapshot = provider.snapshot(lease, context())

    assert snapshot.message_ids == frozenset({"message-one", "message-two"})
    assert transport.requests[0]["headers"] == {
        "Accept": "application/json",
        "X-Fixture-Auth": "Token FIXTURE_API_AUTH",
    }
    assert transport.requests[0]["json"]["recipient"] == "fixture.user@recipient.invalid"
    assert transport.requests[0]["timeout"] == 12.0
    assert transport.requests[0]["max_response_bytes"] == 65536
    assert transport.requests[0]["success_status_codes"] == (200,)


@pytest.mark.parametrize(
    ("update", "field"),
    [
        ({"url": "/relative/messages"}, "url"),
        ({"url": "https://name@mail-api.invalid/messages"}, "url"),
        ({"headers": {"Authorization": "Bearer {token}"}}, "headers"),
        ({"maxPages": 0}, "maxPages"),
        ({"successStatusCodes": [200, 302]}, "successStatusCodes"),
    ],
)
def test_live_mapping_rejects_ambiguous_or_unsafe_configuration(
    update: dict[str, Any], field: str
) -> None:
    value = live_mapping()
    value.update(update)

    with pytest.raises(ValueError, match=field):
        ApiMapping.from_live_mapping(value)


def test_api_provider_enforces_page_message_and_cancellation_bounds() -> None:
    page_bound = ApiMailProvider(
        PaginatedTransport(),
        ApiMapping.from_live_mapping(live_mapping(maxPages=1)),
    )
    with pytest.raises(MailRemoteShapeError):
        page_bound.snapshot(
            page_bound.acquire(
                AddressRef(
                    resource_id="mailbox-fixture",
                    address="fixture.user@recipient.invalid",
                    auth_material="FIXTURE_API_AUTH",
                )
            ),
            context(),
        )

    checks = 0

    def cancelled() -> bool:
        nonlocal checks
        checks += 1
        return checks > 1

    cancel_provider = ApiMailProvider(
        PaginatedTransport(),
        ApiMapping.from_live_mapping(live_mapping()),
        cancelled=cancelled,
    )
    with pytest.raises(MailCancelledError):
        cancel_provider.snapshot(
            cancel_provider.acquire(
                AddressRef(
                    resource_id="mailbox-fixture",
                    address="fixture.user@recipient.invalid",
                    auth_material="FIXTURE_API_AUTH",
                )
            ),
            context(),
        )


def test_curl_transport_rejects_status_redirect_and_oversized_body() -> None:
    redirect = CurlCffiTransport(
        session=FakeCurlSession(FakeResponse({}, status_code=302))
    )
    with pytest.raises(MailTransportError):
        redirect.request(
            method="GET",
            url="https://mail-api.invalid/messages",
            headers={},
            json={},
            timeout=1.0,
            max_response_bytes=64,
            success_status_codes=(200,),
        )

    oversized_response = FakeResponse({"data": "x" * 128})
    oversized = CurlCffiTransport(session=FakeCurlSession(oversized_response))
    with pytest.raises(MailRemoteShapeError):
        oversized.request(
            method="GET",
            url="https://mail-api.invalid/messages",
            headers={},
            json={},
            timeout=1.0,
            max_response_bytes=32,
            success_status_codes=(200,),
        )


def test_live_mapping_input_is_not_mutated() -> None:
    value = live_mapping()
    original = deepcopy(value)

    ApiMapping.from_live_mapping(value)

    assert value == original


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
