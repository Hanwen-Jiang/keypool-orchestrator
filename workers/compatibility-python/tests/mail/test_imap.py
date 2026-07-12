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
from keypool_compat.mail.imap import ImapConfig, StdlibImapTransport


FIXTURE_ROOT = Path(__file__).resolve().parents[4] / "testdata" / "fixtures" / "mail"
FIXTURE_MAIL_AUTH = "FIXTURE_MAIL_AUTH"


class FakeImapConnection:
    def __init__(self, messages: dict[bytes, bytes]) -> None:
        self.messages = messages
        self.login_args: tuple[str, str] | None = None
        self.selected: tuple[str, bool] | None = None
        self.logged_out = False

    def login(self, address: str, auth_material: str) -> tuple[str, list[bytes]]:
        self.login_args = (address, auth_material)
        return "OK", []

    def select(self, folder: str, readonly: bool = False) -> tuple[str, list[bytes]]:
        self.selected = (folder, readonly)
        return "OK", []

    def uid(self, command: str, *_args: Any) -> tuple[str, list[Any]]:
        if command == "SEARCH":
            return "OK", [b" ".join(self.messages)]
        uid = str(_args[0]).encode("ascii")
        return "OK", [(b"FETCH", self.messages[uid])]

    def logout(self) -> tuple[str, list[bytes]]:
        self.logged_out = True
        return "BYE", []


def test_stdlib_imap_transport_uses_uid_and_attempt_inputs() -> None:
    connection = FakeImapConnection(
        {
            b"41": (FIXTURE_ROOT / "alpha-old.eml").read_bytes(),
            b"42": (FIXTURE_ROOT / "alpha-new.eml").read_bytes(),
        }
    )
    transport = StdlibImapTransport(
        ImapConfig.from_live_mapping(imap_config()),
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

    assert [message.message_id for message in messages] == ["41", "42"]
    assert connection.login_args == ("fixture.user@recipient.invalid", FIXTURE_MAIL_AUTH)
    assert connection.selected == ("INBOX", True)
    assert connection.logged_out is True


def imap_config(**updates: Any) -> dict[str, Any]:
    value: dict[str, Any] = {
        "host": "imap.fixture.invalid",
        "port": 993,
        "tlsMode": "implicit",
        "folder": "INBOX",
        "timeoutMs": 12000,
        "maxMessages": 100,
        "maxMessageBytes": 1048576,
    }
    value.update(updates)
    return value


@pytest.mark.parametrize(
    "updates",
    [
        {"host": "https://imap.fixture.invalid"},
        {"port": 0},
        {"tlsMode": "starttls"},
        {"folder": ""},
        {"timeoutMs": 0},
        {"maxMessages": 0},
        {"maxMessageBytes": 100},
    ],
)
def test_imap_live_config_rejects_missing_or_ambiguous_values(updates: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        ImapConfig.from_live_mapping(imap_config(**updates))


def test_imap_transport_cancels_between_fetches_and_logs_out() -> None:
    connection = FakeImapConnection(
        {
            b"41": (FIXTURE_ROOT / "alpha-old.eml").read_bytes(),
            b"42": (FIXTURE_ROOT / "alpha-new.eml").read_bytes(),
        }
    )
    checks = 0

    def cancelled() -> bool:
        nonlocal checks
        checks += 1
        return checks > 2

    transport = StdlibImapTransport(
        ImapConfig.from_live_mapping(imap_config()),
        connector=lambda _config: connection,
        cancelled=cancelled,
    )

    with pytest.raises(MailCancelledError):
        transport.list_messages(mailbox_lease())
    assert connection.logged_out is True


def test_imap_transport_rejects_oversized_messages() -> None:
    connection = FakeImapConnection({b"41": b"x" * 2048})
    transport = StdlibImapTransport(
        ImapConfig.from_live_mapping(imap_config(maxMessageBytes=1024)),
        connector=lambda _config: connection,
    )

    with pytest.raises(MailRemoteShapeError):
        transport.list_messages(mailbox_lease())
    assert connection.logged_out is True


def test_imap_transport_requires_request_scoped_auth() -> None:
    transport = StdlibImapTransport(
        ImapConfig.from_live_mapping(imap_config()),
        connector=lambda _config: FakeImapConnection({}),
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
