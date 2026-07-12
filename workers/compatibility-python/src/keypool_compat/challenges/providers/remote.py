from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
import importlib
import json
import re
import threading
import time
from typing import Any, Protocol
from urllib.parse import SplitResult, urlsplit

from ..contracts import ChallengeRequest


IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
MAX_REQUEST_BYTES = 64 * 1024
MAX_TASK_ID_BYTES = 128
MAX_SECRET_BYTES = 8 * 1024
MAX_URL_BYTES = 2048
MAX_SITE_KEY_BYTES = 1024
CANCEL_TIMEOUT_SECONDS = 2.0


class SolverTransportError(RuntimeError):
    def __init__(self) -> None:
        super().__init__("remote solver transport failed")


class SolverRemoteShapeError(RuntimeError):
    def __init__(self) -> None:
        super().__init__("remote solver response was invalid")


class RemoteSolverCancelled(RuntimeError):
    def __init__(self) -> None:
        super().__init__("remote solver operation was cancelled")


class RemoteSolverFailure(RuntimeError):
    def __init__(self, category: str, code: str, *, retryable: bool = False) -> None:
        super().__init__("remote solver operation failed")
        self.category = category
        self.code = code
        self.retryable = retryable


class SolverTransport(Protocol):
    def post(
        self,
        endpoint: str,
        payload: Mapping[str, Any],
        *,
        timeout_seconds: float,
        max_response_bytes: int,
    ) -> Mapping[str, Any]: ...


class CurlCffiSolverTransport:
    def __init__(self, *, session: Any = None, impersonate: str = "chrome131") -> None:
        if session is None:
            try:
                curl_requests = importlib.import_module("curl_cffi.requests")
            except ImportError as exc:
                raise SolverTransportError from exc
            session = getattr(curl_requests, "Session")()
        self._session = session
        self._impersonate = impersonate

    def post(
        self,
        endpoint: str,
        payload: Mapping[str, Any],
        *,
        timeout_seconds: float,
        max_response_bytes: int,
    ) -> Mapping[str, Any]:
        if (
            not endpoint
            or timeout_seconds <= 0
            or isinstance(max_response_bytes, bool)
            or not isinstance(max_response_bytes, int)
            or max_response_bytes < 1
        ):
            raise SolverTransportError
        ensure_bounded_document(payload, MAX_REQUEST_BYTES)
        try:
            response = self._session.post(
                endpoint,
                json=dict(payload),
                timeout=timeout_seconds,
                allow_redirects=False,
                impersonate=self._impersonate,
            )
        except Exception as exc:
            raise SolverTransportError from exc
        if getattr(response, "status_code", None) != 200:
            raise SolverTransportError
        content = getattr(response, "content", None)
        if not isinstance(content, bytes) or not content or len(content) > max_response_bytes:
            raise SolverRemoteShapeError
        try:
            document = json.loads(content)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise SolverRemoteShapeError from exc
        if not isinstance(document, Mapping) or not all(
            isinstance(name, str) for name in document
        ):
            raise SolverRemoteShapeError
        return document


@dataclass(frozen=True)
class RemoteSolverConfig:
    provider_id: str
    create_endpoint: str
    poll_endpoint: str
    cancel_endpoint: str
    allow_insecure_http: bool
    token_input: str
    timeout_seconds: float
    poll_interval_seconds: float
    max_polls: int
    max_response_bytes: int
    proxy_policy: str

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> RemoteSolverConfig:
        required = {
            "providerId",
            "createEndpoint",
            "pollEndpoint",
            "cancelEndpoint",
            "allowInsecureHTTP",
            "timeoutMs",
            "pollIntervalMs",
            "maxPolls",
            "maxResponseBytes",
            "proxyPolicy",
        }
        allowed = required | {"tokenInput"}
        if (
            not isinstance(value, Mapping)
            or not all(isinstance(name, str) for name in value)
            or set(value) - allowed
            or not required.issubset(value)
        ):
            raise ValueError("remote solver configuration fields are invalid")
        provider_id = scalar_text(value.get("providerId"), "providerId", 64)
        if provider_id not in REMOTE_MAPPINGS:
            raise ValueError("remote solver provider is not verified")
        allow_insecure_http = value.get("allowInsecureHTTP")
        if not isinstance(allow_insecure_http, bool):
            raise ValueError("allowInsecureHTTP must be boolean")
        endpoints = tuple(
            validate_endpoint(
                scalar_text(value.get(name), name, MAX_URL_BYTES),
                allow_insecure_http=allow_insecure_http,
            )
            for name in ("createEndpoint", "pollEndpoint", "cancelEndpoint")
        )
        if len({endpoint_origin(endpoint) for endpoint in endpoints}) != 1:
            raise ValueError("remote solver endpoints must share one origin")
        token_input_value = value.get("tokenInput", "")
        if not isinstance(token_input_value, str) or (
            token_input_value and not IDENTIFIER.fullmatch(token_input_value)
        ):
            raise ValueError("remote solver token input is invalid")
        timeout_ms = bounded_integer(value.get("timeoutMs"), "timeoutMs", 100, 30_000)
        poll_interval_ms = bounded_integer(
            value.get("pollIntervalMs"), "pollIntervalMs", 25, 10_000
        )
        max_polls = bounded_integer(value.get("maxPolls"), "maxPolls", 1, 120)
        max_response_bytes = bounded_integer(
            value.get("maxResponseBytes"), "maxResponseBytes", 1024, 1024 * 1024
        )
        proxy_policy = scalar_text(value.get("proxyPolicy"), "proxyPolicy", 32)
        if proxy_policy != "providerless":
            raise ValueError("remote solver proxy policy is not verified")
        return cls(
            provider_id=provider_id,
            create_endpoint=endpoints[0].geturl(),
            poll_endpoint=endpoints[1].geturl(),
            cancel_endpoint=endpoints[2].geturl(),
            allow_insecure_http=allow_insecure_http,
            token_input=token_input_value,
            timeout_seconds=timeout_ms / 1000,
            poll_interval_seconds=poll_interval_ms / 1000,
            max_polls=max_polls,
            max_response_bytes=max_response_bytes,
            proxy_policy=proxy_policy,
        )


@dataclass(frozen=True)
class RemoteCapabilityMapping:
    task_type: str
    solution_kind: str
    solution_field: str = ""


@dataclass(frozen=True)
class RemoteChallengeSolution:
    challenge_type: str
    token: str = field(default="", repr=False)
    fields: Mapping[str, str] = field(default_factory=dict, repr=False)


REMOTE_MAPPINGS: dict[str, dict[str, RemoteCapabilityMapping]] = {
    "2captcha": {
        "turnstile": RemoteCapabilityMapping(
            task_type="TurnstileTaskProxyless", solution_kind="token", solution_field="token"
        ),
        "hcaptcha": RemoteCapabilityMapping(
            task_type="HCaptchaTaskProxyless",
            solution_kind="token",
            solution_field="gRecaptchaResponse",
        ),
        "tencent": RemoteCapabilityMapping(
            task_type="TencentTaskProxyless", solution_kind="fields"
        ),
    },
    "yescaptcha": {
        "turnstile": RemoteCapabilityMapping(
            task_type="TurnstileTaskProxyless", solution_kind="token", solution_field="token"
        ),
        "hcaptcha": RemoteCapabilityMapping(
            task_type="HCaptchaTaskProxyless",
            solution_kind="token",
            solution_field="gRecaptchaResponse",
        ),
    },
}


def verified_remote_capabilities() -> dict[str, tuple[str, ...]]:
    return {
        provider_id: tuple(capabilities)
        for provider_id, capabilities in REMOTE_MAPPINGS.items()
        if capabilities
    }


class RemoteSolverProvider:
    def __init__(self, config: RemoteSolverConfig, transport: SolverTransport) -> None:
        self._config = config
        self._transport = transport

    def solve(
        self,
        request: ChallengeRequest,
        *,
        token: str,
        deadline_seconds: float,
        cancel: threading.Event,
        now: Callable[[], float] = time.time,
        wait: Callable[[float], bool] | None = None,
    ) -> RemoteChallengeSolution:
        if not isinstance(cancel, threading.Event):
            raise RemoteSolverFailure("invalid_config", "invalid_request")
        if cancel.is_set():
            raise RemoteSolverCancelled
        if not isinstance(deadline_seconds, (int, float)) or deadline_seconds <= now():
            raise RemoteSolverFailure("transient_network", "provider_timeout", retryable=True)
        if token and not valid_secret(token):
            raise RemoteSolverFailure("invalid_config", "invalid_request")
        mapping = REMOTE_MAPPINGS.get(self._config.provider_id, {}).get(request.challenge_type)
        if mapping is None:
            raise RemoteSolverFailure("unsupported_capability", "unsupported")
        if request.interactive:
            raise RemoteSolverFailure("manual_required", "manual_action_required")
        if request.proxy_url:
            raise RemoteSolverFailure("invalid_config", "invalid_request")
        task = build_task(mapping, request)
        create_payload: dict[str, Any] = {"task": task}
        if token:
            create_payload["clientKey"] = token
        task_id = ""
        waiter = wait or cancel.wait
        try:
            create = self._post(
                self._config.create_endpoint,
                create_payload,
                deadline_seconds=deadline_seconds,
                now=now,
            )
            task_id = optional_task_id(create)
            raise_remote_failure(create)
            if not task_id:
                raise SolverRemoteShapeError
            for _poll_index in range(self._config.max_polls):
                if cancel.is_set():
                    raise RemoteSolverCancelled
                remaining = deadline_seconds - now()
                if remaining <= 0:
                    raise RemoteSolverFailure(
                        "transient_network", "provider_timeout", retryable=True
                    )
                if waiter(min(self._config.poll_interval_seconds, remaining)) or cancel.is_set():
                    raise RemoteSolverCancelled
                poll_payload: dict[str, Any] = {"taskId": task_id}
                if token:
                    poll_payload["clientKey"] = token
                result = self._post(
                    self._config.poll_endpoint,
                    poll_payload,
                    deadline_seconds=deadline_seconds,
                    now=now,
                )
                raise_remote_failure(result)
                status = result.get("status")
                if status in {"processing", "idle"}:
                    continue
                if status != "ready":
                    raise SolverRemoteShapeError
                solution = result.get("solution")
                if not isinstance(solution, Mapping):
                    raise SolverRemoteShapeError
                return decode_solution(mapping, request, solution)
            raise RemoteSolverFailure("transient_network", "provider_timeout", retryable=True)
        except RemoteSolverCancelled:
            self._cancel_task(task_id, token)
            raise
        except RemoteSolverFailure:
            self._cancel_task(task_id, token)
            raise
        except SolverTransportError as exc:
            self._cancel_task(task_id, token)
            raise RemoteSolverFailure(
                "transient_network", "provider_unavailable", retryable=True
            ) from exc
        except SolverRemoteShapeError as exc:
            self._cancel_task(task_id, token)
            raise RemoteSolverFailure("fatal", "provider_failed") from exc
        except Exception as exc:
            self._cancel_task(task_id, token)
            raise RemoteSolverFailure("fatal", "provider_failed") from exc

    def _post(
        self,
        endpoint: str,
        payload: Mapping[str, Any],
        *,
        deadline_seconds: float,
        now: Callable[[], float],
    ) -> Mapping[str, Any]:
        remaining = deadline_seconds - now()
        if remaining <= 0:
            raise RemoteSolverFailure("transient_network", "provider_timeout", retryable=True)
        ensure_bounded_document(payload, MAX_REQUEST_BYTES)
        response = self._transport.post(
            endpoint,
            payload,
            timeout_seconds=min(self._config.timeout_seconds, remaining),
            max_response_bytes=self._config.max_response_bytes,
        )
        if not isinstance(response, Mapping) or not all(isinstance(name, str) for name in response):
            raise SolverRemoteShapeError
        ensure_bounded_document(response, self._config.max_response_bytes)
        return response

    def _cancel_task(self, task_id: str, token: str) -> None:
        if not task_id:
            return
        payload: dict[str, Any] = {"taskId": task_id}
        if token:
            payload["clientKey"] = token
        try:
            response = self._transport.post(
                self._config.cancel_endpoint,
                payload,
                timeout_seconds=min(self._config.timeout_seconds, CANCEL_TIMEOUT_SECONDS),
                max_response_bytes=self._config.max_response_bytes,
            )
            if not isinstance(response, Mapping):
                return
            ensure_bounded_document(response, self._config.max_response_bytes)
            raise_remote_failure(response)
            if response.get("status") != "cancelled":
                return
        except Exception:
            return


def build_task(
    mapping: RemoteCapabilityMapping,
    request: ChallengeRequest,
) -> dict[str, Any]:
    validate_challenge_request(request)
    task: dict[str, Any] = {"type": mapping.task_type, "websiteURL": request.website_url}
    metadata = dict(request.metadata)
    if request.challenge_type == "tencent":
        if metadata:
            raise RemoteSolverFailure("invalid_config", "invalid_request")
        task["appId"] = request.site_key
        return task
    task["websiteKey"] = request.site_key
    if request.challenge_type == "turnstile":
        allowed = {"action", "cData", "chlPageData"}
        if set(metadata) - allowed:
            raise RemoteSolverFailure("invalid_config", "invalid_request")
        for source, target in (
            ("action", "action"),
            ("cData", "data"),
            ("chlPageData", "pagedata"),
        ):
            if source in metadata:
                task[target] = bounded_metadata_value(metadata[source])
    elif request.challenge_type == "hcaptcha":
        if set(metadata) - {"rqdata"}:
            raise RemoteSolverFailure("invalid_config", "invalid_request")
        if "rqdata" in metadata:
            task["rqdata"] = bounded_metadata_value(metadata["rqdata"])
    else:
        raise RemoteSolverFailure("unsupported_capability", "unsupported")
    return task


def validate_challenge_request(request: ChallengeRequest) -> None:
    validate_absolute_url(request.website_url)
    if not valid_text(request.site_key, MAX_SITE_KEY_BYTES):
        raise RemoteSolverFailure("invalid_config", "invalid_request")
    if not isinstance(request.metadata, Mapping) or not all(
        isinstance(name, str) for name in request.metadata
    ):
        raise RemoteSolverFailure("invalid_config", "invalid_request")


def decode_solution(
    mapping: RemoteCapabilityMapping,
    request: ChallengeRequest,
    solution: Mapping[str, Any],
) -> RemoteChallengeSolution:
    ensure_bounded_document(solution, MAX_REQUEST_BYTES)
    if mapping.solution_kind == "token":
        token = solution.get(mapping.solution_field)
        if not isinstance(token, str) or not valid_secret(token):
            raise SolverRemoteShapeError
        return RemoteChallengeSolution(challenge_type=request.challenge_type, token=token)
    if mapping.solution_kind != "fields" or request.challenge_type != "tencent":
        raise SolverRemoteShapeError
    ticket = solution.get("ticket")
    randstr = solution.get("randstr")
    app_id = solution.get("appId", request.site_key)
    if (
        not isinstance(ticket, str)
        or not valid_secret(ticket)
        or not isinstance(randstr, str)
        or not valid_secret(randstr)
        or not isinstance(app_id, str)
        or not valid_secret(app_id)
    ):
        raise SolverRemoteShapeError
    if app_id != request.site_key:
        raise SolverRemoteShapeError
    return RemoteChallengeSolution(
        challenge_type=request.challenge_type,
        fields={
            "tencent_captcha_ticket": ticket,
            "tencent_captcha_randstr": randstr,
            "tencent_captcha_app_id": app_id,
        },
    )


def optional_task_id(document: Mapping[str, Any]) -> str:
    value = document.get("taskId")
    if value is None:
        return ""
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise SolverRemoteShapeError
    task_id = str(value)
    if not valid_text(task_id, MAX_TASK_ID_BYTES):
        raise SolverRemoteShapeError
    return task_id


def raise_remote_failure(document: Mapping[str, Any]) -> None:
    error_id = document.get("errorId", 0)
    error_code = document.get("errorCode", "")
    if isinstance(error_id, bool) or not isinstance(error_id, int):
        raise SolverRemoteShapeError
    if not isinstance(error_code, str) or len(error_code.encode("utf-8")) > 128:
        raise SolverRemoteShapeError
    if error_id == 0 and not error_code:
        return
    category, code, retryable = REMOTE_ERROR_MAPPINGS.get(
        error_code,
        ("fatal", "provider_failed", False),
    )
    raise RemoteSolverFailure(category, code, retryable=retryable)


REMOTE_ERROR_MAPPINGS: dict[str, tuple[str, str, bool]] = {
    "ERROR_NO_SLOT_AVAILABLE": ("transient_network", "provider_unavailable", True),
    "ERROR_SERVICE_UNAVAILABLE": ("transient_network", "provider_unavailable", True),
    "ERROR_ZERO_BALANCE": ("invalid_config", "invalid_request", False),
    "ERROR_KEY_DOES_NOT_EXIST": ("invalid_config", "invalid_request", False),
    "ERROR_TASK_NOT_SUPPORTED": ("unsupported_capability", "unsupported", False),
    "ERROR_CAPTCHA_UNSOLVABLE": ("fatal", "provider_failed", False),
}


def validate_endpoint(value: str, *, allow_insecure_http: bool) -> SplitResult:
    parsed = urlsplit(value)
    if (
        parsed.scheme not in {"https", "http"}
        or (parsed.scheme == "http" and not allow_insecure_http)
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or not parsed.path
        or parsed.fragment
    ):
        raise ValueError("remote solver endpoint is invalid")
    try:
        _ = parsed.port
    except ValueError as exc:
        raise ValueError("remote solver endpoint port is invalid") from exc
    return parsed


def endpoint_origin(endpoint: SplitResult) -> tuple[str, str, int | None]:
    return endpoint.scheme.lower(), (endpoint.hostname or "").lower(), endpoint.port


def validate_absolute_url(value: str) -> None:
    parsed = urlsplit(value)
    if (
        not valid_text(value, MAX_URL_BYTES)
        or parsed.scheme not in {"https", "http"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.fragment
    ):
        raise RemoteSolverFailure("invalid_config", "invalid_request")


def bounded_metadata_value(value: Any) -> str:
    if not isinstance(value, str) or not valid_text(value, 2048):
        raise RemoteSolverFailure("invalid_config", "invalid_request")
    return value


def scalar_text(value: Any, field_name: str, maximum_bytes: int) -> str:
    if not isinstance(value, str) or not valid_text(value, maximum_bytes):
        raise ValueError(f"{field_name} is invalid")
    return value


def bounded_integer(value: Any, field_name: str, minimum: int, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
        raise ValueError(f"{field_name} is invalid")
    return value


def valid_secret(value: str) -> bool:
    return valid_text(value, MAX_SECRET_BYTES)


def valid_text(value: str, maximum_bytes: int) -> bool:
    return bool(
        value
        and len(value.encode("utf-8")) <= maximum_bytes
        and not any(ord(character) < 0x20 or ord(character) == 0x7F for character in value)
    )


def ensure_bounded_document(value: Any, maximum_bytes: int) -> None:
    try:
        encoded = json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise SolverRemoteShapeError from exc
    if len(encoded) > maximum_bytes:
        raise SolverRemoteShapeError
