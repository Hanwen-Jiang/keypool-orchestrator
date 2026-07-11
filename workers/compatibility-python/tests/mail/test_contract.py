from __future__ import annotations

from collections.abc import Callable
from datetime import timedelta
import json
from pathlib import Path
from typing import Any, Protocol

import pytest

from keypool_compat.mail.api import ApiMailProvider, ApiMapping
from keypool_compat.mail.contracts import AddressRef, MailProvider, RawMail, SiteContext
from keypool_compat.mail.imap import ImapMailProvider
from keypool_compat.mail.pop3 import Pop3MailProvider


FIXTURE_ROOT = Path(__file__).resolve().parents[4] / "testdata" / "fixtures" / "mail"
FIXTURE_OTP_VALUE = "F1X2T3"


class ProviderFactory(Protocol):
    def __call__(
        self, fixture: dict[str, Any]
    ) -> tuple[MailProvider, Callable[[], None]]: ...


class FixtureApiTransport:
    def __init__(self, messages: list[dict[str, Any]]) -> None:
        self.messages = messages
        self.requests: list[dict[str, Any]] = []

    def request(self, **request: Any) -> dict[str, Any]:
        self.requests.append(request)
        return {"data": {"messages": self.messages, "next_cursor": ""}}


class FixtureRawTransport:
    def __init__(self, messages: list[RawMail]) -> None:
        self.messages = messages

    def list_messages(self, _lease: object) -> list[RawMail]:
        return list(self.messages)


def load_fixture() -> dict[str, Any]:
    return json.loads((FIXTURE_ROOT / "otp-messages.json").read_text(encoding="utf-8"))


def raw_messages(items: list[dict[str, Any]]) -> list[RawMail]:
    return [
        RawMail(
            message_id=item["id"],
            content=(FIXTURE_ROOT / item["emlFile"]).read_bytes(),
        )
        for item in items
    ]


def api_provider(fixture: dict[str, Any]) -> tuple[MailProvider, Callable[[], None]]:
    transport = FixtureApiTransport(fixture["before"])
    provider = ApiMailProvider(transport, ApiMapping.from_mapping(fixture["apiMapping"]))

    def advance() -> None:
        transport.messages = fixture["after"]

    return provider, advance


def imap_provider(fixture: dict[str, Any]) -> tuple[MailProvider, Callable[[], None]]:
    transport = FixtureRawTransport(raw_messages(fixture["before"]))
    provider = ImapMailProvider(transport)

    def advance() -> None:
        transport.messages = raw_messages(fixture["after"])

    return provider, advance


def pop3_provider(fixture: dict[str, Any]) -> tuple[MailProvider, Callable[[], None]]:
    transport = FixtureRawTransport(raw_messages(fixture["before"]))
    provider = Pop3MailProvider(transport)

    def advance() -> None:
        transport.messages = raw_messages(fixture["after"])

    return provider, advance


@pytest.mark.parametrize("provider_factory", [api_provider, imap_provider, pop3_provider])
def test_mailbox_contract(provider_factory: ProviderFactory) -> None:
    fixture = load_fixture()
    provider, advance = provider_factory(fixture)
    address_ref = AddressRef.from_mapping(fixture["address"])
    site = SiteContext.from_mapping(fixture["site"])

    lease = provider.acquire(address_ref)
    snapshot = provider.snapshot(lease, site)
    advance()
    code = provider.poll(
        lease,
        snapshot,
        site,
        deadline=site.requested_after + timedelta(seconds=60),
    )

    assert snapshot.message_ids == frozenset({"message-old"})
    assert code.message_id == "message-new"
    assert code.value_ref.scheme == "transient"
    assert code.reveal() == FIXTURE_OTP_VALUE
