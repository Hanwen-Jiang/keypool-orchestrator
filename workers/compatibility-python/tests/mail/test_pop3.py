from __future__ import annotations

from pathlib import Path

from keypool_compat.mail.contracts import AddressRef, MailboxLease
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
        Pop3Config(host="pop.fixture.invalid", port=995, use_ssl=True),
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
