from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import poplib
from typing import Any, Protocol

from .contracts import MailMessage, MailboxLease, RawMail
from .correlation import CorrelatingMailProvider, parse_raw_mail


class Pop3Transport(Protocol):
    def list_messages(self, lease: MailboxLease) -> list[RawMail]: ...


@dataclass(frozen=True)
class Pop3Config:
    host: str
    port: int = 995
    use_ssl: bool = True
    timeout_seconds: float = 15.0
    max_messages: int = 100


class StdlibPop3Transport:
    def __init__(
        self,
        config: Pop3Config,
        *,
        connector: Callable[[Pop3Config], Any] | None = None,
    ) -> None:
        if not config.host or not 1 <= config.port <= 65535 or config.max_messages < 1:
            raise ValueError("POP3 configuration is invalid")
        self._config = config
        self._connector = connector or connect_pop3

    def list_messages(self, lease: MailboxLease) -> list[RawMail]:
        if not lease.address_ref.auth_material:
            raise ValueError("POP3 attempt auth material is required")
        connection = self._connector(self._config)
        try:
            connection.user(lease.address_ref.address)
            connection.pass_(lease.address_ref.auth_material)
            _status, lines, _size = connection.uidl()
            entries: list[tuple[int, str]] = []
            for line in lines[-self._config.max_messages :]:
                text = line.decode("utf-8", errors="replace") if isinstance(line, bytes) else str(line)
                parts = text.split()
                if len(parts) >= 2 and parts[0].isdigit() and parts[1]:
                    entries.append((int(parts[0]), parts[1]))
            messages: list[RawMail] = []
            for index, message_id in entries:
                _reply, message_lines, _octets = connection.retr(index)
                content = b"\r\n".join(
                    line if isinstance(line, bytes) else str(line).encode("utf-8")
                    for line in message_lines
                )
                messages.append(RawMail(message_id=message_id, content=content))
            return messages
        finally:
            try:
                connection.quit()
            except Exception:
                pass


class Pop3MailProvider(CorrelatingMailProvider):
    def __init__(self, transport: Pop3Transport, **options: Any) -> None:
        super().__init__(**options)
        self._transport = transport

    def _messages(self, lease: MailboxLease) -> list[MailMessage]:
        return [parse_raw_mail(message) for message in self._transport.list_messages(lease)]


def connect_pop3(config: Pop3Config) -> Any:
    connection_type = poplib.POP3_SSL if config.use_ssl else poplib.POP3
    return connection_type(config.host, config.port, timeout=config.timeout_seconds)
