from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import imaplib
from typing import Any, Protocol

from .contracts import MailMessage, MailboxLease, RawMail
from .correlation import CorrelatingMailProvider, parse_raw_mail


class ImapTransport(Protocol):
    def list_messages(self, lease: MailboxLease) -> list[RawMail]: ...


@dataclass(frozen=True)
class ImapConfig:
    host: str
    port: int = 993
    use_ssl: bool = True
    folder: str = "INBOX"
    timeout_seconds: float = 15.0
    max_messages: int = 100


class StdlibImapTransport:
    def __init__(
        self,
        config: ImapConfig,
        *,
        connector: Callable[[ImapConfig], Any] | None = None,
    ) -> None:
        if not config.host or not 1 <= config.port <= 65535 or config.max_messages < 1:
            raise ValueError("IMAP configuration is invalid")
        self._config = config
        self._connector = connector or connect_imap

    def list_messages(self, lease: MailboxLease) -> list[RawMail]:
        if not lease.address_ref.auth_material:
            raise ValueError("IMAP attempt auth material is required")
        connection = self._connector(self._config)
        try:
            connection.login(lease.address_ref.address, lease.address_ref.auth_material)
            status, _ = connection.select(self._config.folder, readonly=True)
            if status != "OK":
                return []
            status, data = connection.uid("SEARCH", None, "ALL")
            if status != "OK" or not data or not data[0]:
                return []
            raw_ids = data[0].split()[-self._config.max_messages :]
            messages: list[RawMail] = []
            for raw_id in raw_ids:
                message_id = raw_id.decode("ascii") if isinstance(raw_id, bytes) else str(raw_id)
                fetch_status, fetched = connection.uid(
                    "FETCH", message_id, "(BODY.PEEK[])"
                )
                if fetch_status != "OK":
                    continue
                content = first_imap_content(fetched)
                if content is not None:
                    messages.append(RawMail(message_id=message_id, content=content))
            return messages
        finally:
            try:
                connection.logout()
            except Exception:
                pass


class ImapMailProvider(CorrelatingMailProvider):
    def __init__(self, transport: ImapTransport, **options: Any) -> None:
        super().__init__(**options)
        self._transport = transport

    def _messages(self, lease: MailboxLease) -> list[MailMessage]:
        return [parse_raw_mail(message) for message in self._transport.list_messages(lease)]


def connect_imap(config: ImapConfig) -> Any:
    connection_type = imaplib.IMAP4_SSL if config.use_ssl else imaplib.IMAP4
    return connection_type(config.host, config.port, timeout=config.timeout_seconds)


def first_imap_content(fetched: Any) -> bytes | None:
    for item in fetched or ():
        if isinstance(item, tuple) and len(item) >= 2 and isinstance(item[1], bytes):
            return item[1]
        if isinstance(item, bytes) and item:
            return item
    return None
