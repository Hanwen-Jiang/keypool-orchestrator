from __future__ import annotations

from pathlib import Path
from typing import Any

from keypool_compat.mail.contracts import AddressRef, MailboxLease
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
        ImapConfig(host="imap.fixture.invalid", port=993, use_ssl=True),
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
