from __future__ import annotations

from dataclasses import dataclass
import importlib
import json
import re
from typing import Any, Mapping, Protocol
from urllib.parse import urlsplit

from .contracts import (
    MailCancelledError,
    MailMessage,
    MailRemoteShapeError,
    MailTransportError,
    MailboxLease,
    parse_datetime,
)
from .correlation import CorrelatingMailProvider


HEADER_NAME = re.compile(r"^[!#$%&'*+.^_`|~0-9A-Za-z-]{1,128}$")
PATH_VALUE = re.compile(r"^[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)*$")
PLACEHOLDER = re.compile(r"\{([^{}]+)\}")
LIVE_MAPPING_FIELDS = frozenset(
    {
        "method",
        "url",
        "allowInsecureHTTP",
        "headers",
        "requestBody",
        "itemsPath",
        "nextCursorPath",
        "cursorRequestField",
        "timeoutMs",
        "pollIntervalMs",
        "maxPages",
        "maxResponseBytes",
        "maxMessages",
        "successStatusCodes",
        "fields",
    }
)


class MailAPIDependencyUnavailable(RuntimeError):
    def __init__(self) -> None:
        super().__init__("mail API dependency is unavailable")


class ApiTransport(Protocol):
    def request(self, **request: Any) -> Mapping[str, Any]: ...


class CurlCffiTransport:
    def __init__(self, *, session: Any = None, impersonate: str = "chrome131") -> None:
        if session is None:
            try:
                curl_requests = importlib.import_module("curl_cffi.requests")
            except ImportError as exc:
                raise MailAPIDependencyUnavailable from exc
            session = getattr(curl_requests, "Session")()
        self._session = session
        self._impersonate = impersonate

    def request(self, **request: Any) -> Mapping[str, Any]:
        max_response_bytes = request.pop("max_response_bytes", None)
        success_status_codes = request.pop("success_status_codes", None)
        if (
            isinstance(max_response_bytes, bool)
            or not isinstance(max_response_bytes, int)
            or max_response_bytes < 1
            or not isinstance(success_status_codes, tuple)
            or not success_status_codes
        ):
            raise MailTransportError
        try:
            response = self._session.request(
                **request,
                allow_redirects=False,
                impersonate=self._impersonate,
            )
        except Exception as exc:
            raise MailTransportError from exc
        status_code = getattr(response, "status_code", None)
        if status_code not in success_status_codes:
            raise MailTransportError
        content = getattr(response, "content", None)
        if not isinstance(content, bytes):
            raise MailRemoteShapeError
        if len(content) > max_response_bytes:
            raise MailRemoteShapeError
        try:
            payload = json.loads(content)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise MailRemoteShapeError from exc
        if not isinstance(payload, Mapping):
            raise MailRemoteShapeError
        return payload


@dataclass(frozen=True)
class ApiFields:
    message_id: str
    sender: str
    subject: str
    text_body: str
    html_body: str
    received_at: str


@dataclass(frozen=True)
class ApiMapping:
    method: str
    url: str
    headers: Mapping[str, str]
    request_body: Mapping[str, Any]
    items_path: str
    next_cursor_path: str
    cursor_request_field: str
    fields: ApiFields
    timeout_seconds: float
    poll_interval_seconds: float
    max_pages: int
    max_response_bytes: int
    max_messages: int
    success_status_codes: tuple[int, ...]
    allow_insecure_http: bool

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> ApiMapping:
        return cls._from_mapping(value, live=False)

    @classmethod
    def from_live_mapping(cls, value: Mapping[str, Any]) -> ApiMapping:
        return cls._from_mapping(value, live=True)

    @classmethod
    def _from_mapping(cls, value: Mapping[str, Any], *, live: bool) -> ApiMapping:
        if not isinstance(value, Mapping) or not all(isinstance(key, str) for key in value):
            raise ValueError("mail API mapping is invalid")
        if live and set(value) != LIVE_MAPPING_FIELDS:
            raise ValueError("mail API live mapping fields are invalid")
        fields = value.get("fields")
        if not isinstance(fields, Mapping):
            raise ValueError("mail API field mapping is required")
        if set(fields) != {
            "messageId",
            "sender",
            "subject",
            "textBody",
            "htmlBody",
            "receivedAt",
        }:
            raise ValueError("mail API fields are invalid")
        method = str(value.get("method") or "").upper()
        url = str(value.get("url") or "")
        allow_insecure_http = value.get("allowInsecureHTTP", False)
        if method not in {"GET", "POST"} or not isinstance(allow_insecure_http, bool):
            raise ValueError("mail API method and URL are required")
        validate_api_url(url, allow_insecure_http=allow_insecure_http)
        headers = decode_headers(value.get("headers", {}))
        request_body = value.get("requestBody", {})
        if not isinstance(request_body, Mapping):
            raise ValueError("mail API requestBody is invalid")
        validate_template(request_body, "requestBody")
        items_path = required_path(value.get("itemsPath"), "itemsPath")
        next_cursor_path = optional_path(value.get("nextCursorPath", ""), "nextCursorPath")
        cursor_request_field = optional_path(
            value.get("cursorRequestField", ""), "cursorRequestField"
        )
        if bool(next_cursor_path) != bool(cursor_request_field):
            raise ValueError("mail API cursor fields must be configured together")
        mapped_fields = ApiFields(
            message_id=required_path(fields.get("messageId"), "fields.messageId"),
            sender=required_path(fields.get("sender"), "fields.sender"),
            subject=required_path(fields.get("subject"), "fields.subject"),
            text_body=required_path(fields.get("textBody"), "fields.textBody"),
            html_body=required_path(fields.get("htmlBody"), "fields.htmlBody"),
            received_at=required_path(fields.get("receivedAt"), "fields.receivedAt"),
        )
        timeout_ms = bounded_integer(value.get("timeoutMs", 15000), "timeoutMs", 100, 60000)
        poll_interval_ms = bounded_integer(
            value.get("pollIntervalMs", 50), "pollIntervalMs", 25, 60000
        )
        max_pages = bounded_integer(value.get("maxPages", 10), "maxPages", 1, 20)
        max_response_bytes = bounded_integer(
            value.get("maxResponseBytes", 1024 * 1024),
            "maxResponseBytes",
            1024,
            4 * 1024 * 1024,
        )
        max_messages = bounded_integer(value.get("maxMessages", 500), "maxMessages", 1, 1000)
        statuses_value = value.get("successStatusCodes", [200])
        if (
            not isinstance(statuses_value, list)
            or not statuses_value
            or len(statuses_value) > 8
            or any(
                isinstance(status, bool) or not isinstance(status, int) or not 200 <= status <= 299
                for status in statuses_value
            )
            or len(set(statuses_value)) != len(statuses_value)
        ):
            raise ValueError("mail API successStatusCodes are invalid")
        return cls(
            method=method,
            url=url,
            headers=headers,
            request_body={str(key): item for key, item in request_body.items()},
            items_path=items_path,
            next_cursor_path=next_cursor_path,
            cursor_request_field=cursor_request_field,
            fields=mapped_fields,
            timeout_seconds=timeout_ms / 1000,
            poll_interval_seconds=poll_interval_ms / 1000,
            max_pages=max_pages,
            max_response_bytes=max_response_bytes,
            max_messages=max_messages,
            success_status_codes=tuple(statuses_value),
            allow_insecure_http=allow_insecure_http,
        )


class ApiMailProvider(CorrelatingMailProvider):
    def __init__(self, transport: ApiTransport, mapping: ApiMapping, **options: Any) -> None:
        options.setdefault("poll_interval_seconds", mapping.poll_interval_seconds)
        super().__init__(**options)
        self._transport = transport
        self._mapping = mapping

    def _messages(self, lease: MailboxLease) -> list[MailMessage]:
        messages: list[MailMessage] = []
        request_body = render_template(
            self._mapping.request_body,
            lease.address_ref.address,
            lease.address_ref.auth_material,
        )
        headers = render_template(
            self._mapping.headers,
            lease.address_ref.address,
            lease.address_ref.auth_material,
        )
        if not isinstance(headers, Mapping):
            raise ValueError("mail API headers are invalid")
        seen_cursors: set[str] = set()
        seen_messages: set[str] = set()
        cursor = ""
        for page_index in range(self._mapping.max_pages):
            if self._cancelled():
                raise MailCancelledError("mail polling was cancelled")
            page_body = dict(request_body)
            if cursor and self._mapping.cursor_request_field:
                set_path(page_body, self._mapping.cursor_request_field, cursor)
            response = self._transport.request(
                method=self._mapping.method,
                url=self._mapping.url,
                headers=dict(headers),
                json=page_body,
                timeout=self._mapping.timeout_seconds,
                max_response_bytes=self._mapping.max_response_bytes,
                success_status_codes=self._mapping.success_status_codes,
            )
            ensure_bounded_response(response, self._mapping.max_response_bytes)
            items = read_path(response, self._mapping.items_path)
            if not isinstance(items, list):
                raise MailRemoteShapeError
            if len(messages) + len(items) > self._mapping.max_messages:
                raise MailRemoteShapeError
            for item in items:
                if not isinstance(item, Mapping):
                    raise MailRemoteShapeError
                fields = self._mapping.fields
                message_id = scalar_string(read_path(item, fields.message_id))
                received_at = scalar_string(read_path(item, fields.received_at))
                if not message_id or not received_at:
                    raise MailRemoteShapeError
                if message_id in seen_messages:
                    raise MailRemoteShapeError
                seen_messages.add(message_id)
                messages.append(
                    MailMessage(
                        message_id=message_id,
                        sender=scalar_string(read_path(item, fields.sender)),
                        subject=scalar_string(read_path(item, fields.subject)),
                        text_body=scalar_string(read_path(item, fields.text_body)),
                        html_body=scalar_string(read_path(item, fields.html_body)),
                        received_at=parse_api_datetime(received_at),
                    )
                )
            cursor = scalar_string(read_path(response, self._mapping.next_cursor_path))
            if not cursor:
                return messages
            if not self._mapping.cursor_request_field or cursor in seen_cursors:
                raise MailRemoteShapeError
            seen_cursors.add(cursor)
            if page_index + 1 >= self._mapping.max_pages:
                raise MailRemoteShapeError
        raise MailRemoteShapeError


def read_path(value: Any, path: str) -> Any:
    current = value
    for segment in path.split(".") if path else ():
        if not isinstance(current, Mapping) or segment not in current:
            return None
        current = current[segment]
    return current


def render_template(value: Any, address: str, auth_material: str = "") -> Any:
    if isinstance(value, str):
        validate_template(value, "template")
        if "{auth}" in value and not auth_material:
            raise ValueError("mail API auth template requires auth material")
        return value.replace("{address}", address).replace("{auth}", auth_material)
    if isinstance(value, list):
        return [render_template(item, address, auth_material) for item in value]
    if isinstance(value, Mapping):
        return {
            str(key): render_template(item, address, auth_material)
            for key, item in value.items()
        }
    return value


def set_path(value: dict[str, Any], path: str, item: Any) -> None:
    segments = [segment for segment in path.split(".") if segment]
    if not segments:
        return
    current = value
    for segment in segments[:-1]:
        child = current.get(segment)
        if not isinstance(child, dict):
            child = {}
            current[segment] = child
        current = child
    current[segments[-1]] = item


def validate_api_url(value: str, *, allow_insecure_http: bool) -> None:
    parsed = urlsplit(value)
    if (
        parsed.scheme not in {"https", "http"}
        or (parsed.scheme == "http" and not allow_insecure_http)
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.fragment
    ):
        raise ValueError("mail API url is invalid")


def decode_headers(value: Any) -> dict[str, str]:
    if not isinstance(value, Mapping) or len(value) > 32:
        raise ValueError("mail API headers are invalid")
    headers: dict[str, str] = {}
    for name, item in value.items():
        if (
            not isinstance(name, str)
            or not HEADER_NAME.fullmatch(name)
            or not isinstance(item, str)
            or len(item) > 4096
            or "\r" in item
            or "\n" in item
        ):
            raise ValueError("mail API headers are invalid")
        validate_template(item, "headers")
        headers[name] = item
    return headers


def validate_template(value: Any, field: str) -> None:
    if isinstance(value, str):
        placeholders = PLACEHOLDER.findall(value)
        if any(name not in {"address", "auth"} for name in placeholders):
            raise ValueError(f"mail API {field} template is invalid")
        stripped = PLACEHOLDER.sub("", value)
        if "{" in stripped or "}" in stripped:
            raise ValueError(f"mail API {field} template is invalid")
        return
    if isinstance(value, list):
        if len(value) > 128:
            raise ValueError(f"mail API {field} template is invalid")
        for item in value:
            validate_template(item, field)
        return
    if isinstance(value, Mapping):
        if len(value) > 128 or not all(isinstance(key, str) for key in value):
            raise ValueError(f"mail API {field} template is invalid")
        for item in value.values():
            validate_template(item, field)
        return
    if value is not None and not isinstance(value, (bool, int, float)):
        raise ValueError(f"mail API {field} template is invalid")


def required_path(value: Any, field: str) -> str:
    if not isinstance(value, str) or not PATH_VALUE.fullmatch(value):
        raise ValueError(f"mail API {field} is invalid")
    return value


def optional_path(value: Any, field: str) -> str:
    if value == "":
        return ""
    return required_path(value, field)


def bounded_integer(value: Any, field: str, minimum: int, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
        raise ValueError(f"mail API {field} is invalid")
    return value


def scalar_string(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise MailRemoteShapeError
    result = str(value)
    if len(result.encode("utf-8")) > 1024 * 1024:
        raise MailRemoteShapeError
    return result


def parse_api_datetime(value: str) -> Any:
    try:
        return parse_datetime(value)
    except (TypeError, ValueError) as exc:
        raise MailRemoteShapeError from exc


def ensure_bounded_response(value: Mapping[str, Any], maximum: int) -> None:
    try:
        encoded = json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise MailRemoteShapeError from exc
    if len(encoded) > maximum:
        raise MailRemoteShapeError
