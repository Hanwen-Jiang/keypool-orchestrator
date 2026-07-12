from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from keypool_compat.mail.contracts import (
    AddressRef,
    MailCancelledError,
    MailRemoteShapeError,
    MailboxLease,
)
from keypool_compat.mail.pop3 import Pop3Config, StdlibPop3Transport


FIXTURE_ROOT = Path(__file__).resolve().parents[4] / "testdata" / "fixtures" / "mail"
FIXTURE_MAIL_AUTH = "FIXTURE_MAIL_AUTH"


class FakePop3Connection:
    def __init__(self, messages: list[tuple[str, bytes]]) -> None:
        self.messages = messages
        self.user_value = ""
        self.auth_value = ""
        self.closed = False

    def user(self, value: str) -> bytes:
        self.user_value = value
        return b"+OK"

    def pass_(self, value: str) -> bytes:
        self.auth_value = value
        return b"+OK"

    def uidl(self) -> tuple[bytes, list[bytes], int]:
        lines = [f"{index} {uid}".encode("ascii") for index, (uid, _raw) in enumerate(self.messages, 1)]
        return b"+OK", lines, len(lines)

    def retr(self, index: int) -> tuple[bytes, list[bytes], int]:
        raw = self.messages[index - 1][1]
        lines = raw.splitlines()
        return b"+OK", lines, len(raw)

    def quit(self) -> bytes:
        self.closed = True
        return b"+OK"


def test_stdlib_pop3_transport_uses_uidl_and_attempt_inputs() -> None:
    connection = FakePop3Connection(
        [
            ("uid-old", (FIXTURE_ROOT / "alpha-old.eml").read_bytes()),
            ("uid-new", (FIXTURE_ROOT / "alpha-new.eml").read_bytes()),
        ]
    )
    transport = StdlibPop3Transport(
        Pop3Config.from_live_mapping(pop3_config()),
        connector=lambda _config: connection,
    )
    lease = MailboxLease(
        resource_id="mailbox-fixture",
        address_ref=AddressRef(
            resource_id="mailbox-fixture",
            address="fixture.user@recipient.invalid",
            auth_material=FIXTURE_MAIL_AUTH,
        ),
    )

    messages = transport.list_messages(lease)

    assert [message.message_id for message in messages] == ["uid-old", "uid-new"]
    assert connection.user_value == "fixture.user@recipient.invalid"
    assert connection.auth_value == FIXTURE_MAIL_AUTH
    assert connection.closed is True


def pop3_config(**updates: Any) -> dict[str, Any]:
    value: dict[str, Any] = {
        "host": "pop.fixture.invalid",
        "port": 995,
        "tlsMode": "implicit",
        "timeoutMs": 12000,
        "maxMessages": 100,
        "maxMessageBytes": 1048576,
    }
    value.update(updates)
    return value


@pytest.mark.parametrize(
    "updates",
    [
        {"host": "pop fixture invalid"},
        {"port": 65536},
        {"tlsMode": "starttls"},
        {"timeoutMs": 0},
        {"maxMessages": 0},
        {"maxMessageBytes": 100},
    ],
)
def test_pop3_live_config_rejects_missing_or_ambiguous_values(updates: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        Pop3Config.from_live_mapping(pop3_config(**updates))


def test_pop3_transport_cancels_between_retrievals_and_quits() -> None:
    connection = FakePop3Connection(
        [
            ("uid-old", (FIXTURE_ROOT / "alpha-old.eml").read_bytes()),
            ("uid-new", (FIXTURE_ROOT / "alpha-new.eml").read_bytes()),
        ]
    )
    checks = 0

    def cancelled() -> bool:
        nonlocal checks
        checks += 1
        return checks > 2

    transport = StdlibPop3Transport(
        Pop3Config.from_live_mapping(pop3_config()),
        connector=lambda _config: connection,
        cancelled=cancelled,
    )

    with pytest.raises(MailCancelledError):
        transport.list_messages(mailbox_lease())
    assert connection.closed is True


def test_pop3_transport_rejects_duplicate_uidl_and_oversized_messages() -> None:
    duplicate = FakePop3Connection(
        [
            ("uid-same", (FIXTURE_ROOT / "alpha-old.eml").read_bytes()),
            ("uid-same", (FIXTURE_ROOT / "alpha-new.eml").read_bytes()),
        ]
    )
    duplicate_transport = StdlibPop3Transport(
        Pop3Config.from_live_mapping(pop3_config()),
        connector=lambda _config: duplicate,
    )
    with pytest.raises(MailRemoteShapeError):
        duplicate_transport.list_messages(mailbox_lease())

    oversized = FakePop3Connection([("uid-large", b"x" * 2048)])
    oversized_transport = StdlibPop3Transport(
        Pop3Config.from_live_mapping(pop3_config(maxMessageBytes=1024)),
        connector=lambda _config: oversized,
    )
    with pytest.raises(MailRemoteShapeError):
        oversized_transport.list_messages(mailbox_lease())
    assert duplicate.closed is True
    assert oversized.closed is True


def test_pop3_transport_requires_request_scoped_auth() -> None:
    transport = StdlibPop3Transport(
        Pop3Config.from_live_mapping(pop3_config()),
        connector=lambda _config: FakePop3Connection([]),
    )

    with pytest.raises(ValueError, match="auth material"):
        transport.list_messages(mailbox_lease(auth_material=""))


def mailbox_lease(*, auth_material: str = FIXTURE_MAIL_AUTH) -> MailboxLease:
    return MailboxLease(
        resource_id="mailbox-fixture",
        address_ref=AddressRef(
            resource_id="mailbox-fixture",
            address="fixture.user@recipient.invalid",
            auth_material=auth_material,
        ),
    )
