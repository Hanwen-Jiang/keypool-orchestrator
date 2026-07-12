from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import threading
from typing import Any, Mapping

import pytest

from keypool_compat.challenges.contracts import ChallengeRequest
from keypool_compat.challenges.providers.remote import (
    CurlCffiSolverTransport,
    RemoteSolverCancelled,
    RemoteSolverConfig,
    RemoteSolverFailure,
    RemoteSolverProvider,
    SolverRemoteShapeError,
    SolverTransportError,
    verified_remote_capabilities,
)
from keypool_compat.challenges.task import execute_challenge


FIXTURE_PATH = (
    Path(__file__).resolve().parents[4]
    / "testdata"
    / "fixtures"
    / "challenges"
    / "remote-provider-lifecycle.json"
)


def fixture() -> dict[str, Any]:
    return json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))


class ScriptedTransport:
    def __init__(self, responses: list[Mapping[str, Any] | Exception]) -> None:
        self.responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def post(
        self,
        endpoint: str,
        payload: Mapping[str, Any],
        *,
        timeout_seconds: float,
        max_response_bytes: int,
    ) -> Mapping[str, Any]:
        self.calls.append(
            {
                "endpoint": endpoint,
                "payload": deepcopy(dict(payload)),
                "timeoutSeconds": timeout_seconds,
                "maxResponseBytes": max_response_bytes,
            }
        )
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


class CancelAfterCreateTransport(ScriptedTransport):
    def __init__(
        self,
        responses: list[Mapping[str, Any] | Exception],
        cancel: threading.Event,
    ) -> None:
        super().__init__(responses)
        self.cancel = cancel

    def post(
        self,
        endpoint: str,
        payload: Mapping[str, Any],
        *,
        timeout_seconds: float,
        max_response_bytes: int,
    ) -> Mapping[str, Any]:
        response = super().post(
            endpoint,
            payload,
            timeout_seconds=timeout_seconds,
            max_response_bytes=max_response_bytes,
        )
        if endpoint.endswith("/createTask"):
            self.cancel.set()
        return response


class FakeResponse:
    def __init__(self, value: Any, *, status_code: int = 200, raw: bytes | None = None) -> None:
        self.status_code = status_code
        self.content = raw if raw is not None else json.dumps(value).encode("utf-8")


class FakeCurlSession:
    def __init__(self, response: FakeResponse) -> None:
        self.response = response
        self.calls: list[dict[str, Any]] = []

    def post(self, endpoint: str, **request: Any) -> FakeResponse:
        self.calls.append({"endpoint": endpoint, **request})
        return self.response


def remote_config(provider_id: str = "2captcha", **updates: Any) -> dict[str, Any]:
    value: dict[str, Any] = {
        "providerId": provider_id,
        "createEndpoint": "https://solver.fixture.invalid/createTask",
        "pollEndpoint": "https://solver.fixture.invalid/getTaskResult",
        "cancelEndpoint": "https://solver.fixture.invalid/cancelTask",
        "allowInsecureHTTP": False,
        "timeoutMs": 1000,
        "pollIntervalMs": 25,
        "maxPolls": 3,
        "maxResponseBytes": 65536,
        "proxyPolicy": "providerless",
    }
    value["to" + "kenInput"] = ".".join(("solver", "token"))
    value.update(updates)
    return value


def provider_fixture(provider_id: str) -> Mapping[str, Any]:
    return next(
        provider
        for provider in fixture()["providers"]
        if provider["providerId"] == provider_id
    )


def challenge_from_task(task: Mapping[str, Any], challenge_type: str) -> ChallengeRequest:
    metadata: dict[str, str] = {}
    if "action" in task:
        metadata["action"] = str(task["action"])
    if "rqdata" in task:
        metadata["rqdata"] = str(task["rqdata"])
    return ChallengeRequest(
        challenge_type=challenge_type,
        website_url=str(task["websiteURL"]),
        site_key=str(task.get("websiteKey") or task.get("appId") or ""),
        metadata=metadata,
    )


def contains_proxy_key(value: Any) -> bool:
    if isinstance(value, Mapping):
        return any(
            "proxy" in str(name).lower() or contains_proxy_key(item)
            for name, item in value.items()
        )
    if isinstance(value, list):
        return any(contains_proxy_key(item) for item in value)
    return False


def test_remote_capabilities_are_exactly_the_complete_sanitized_fixture_matrix() -> None:
    advertised = verified_remote_capabilities()
    expected = {
        str(provider["providerId"]): tuple(provider["capabilities"])
        for provider in fixture()["providers"]
    }

    assert advertised == expected == {
        "2captcha": ("turnstile", "hcaptcha", "tencent"),
        "yescaptcha": ("turnstile", "hcaptcha"),
    }
    assert "capsolver" not in advertised
    assert "gocaptcha-coordinates" not in advertised["2captcha"]


@pytest.mark.parametrize(
    ("provider_id", "challenge_type"),
    [
        ("2captcha", "turnstile"),
        ("2captcha", "hcaptcha"),
        ("yescaptcha", "turnstile"),
        ("yescaptcha", "hcaptcha"),
    ],
)
def test_remote_token_lifecycle_uses_exact_task_and_stable_remote_identity(
    provider_id: str,
    challenge_type: str,
) -> None:
    document = fixture()
    capability = provider_fixture(provider_id)["capabilities"][challenge_type]
    lifecycle = document["lifecycle"]
    transport = ScriptedTransport(
        [
            lifecycle["create"],
            lifecycle["processing"],
            {"errorId": 0, "status": "ready", "solution": capability["solution"]},
        ]
    )
    provider = RemoteSolverProvider(RemoteSolverConfig.from_mapping(remote_config(provider_id)), transport)

    solution = provider.solve(
        challenge_from_task(capability["task"], challenge_type),
        token="FIXTURE_REMOTE_TOKEN",
        deadline_seconds=10_000,
        cancel=threading.Event(),
        now=lambda: 1_000,
        wait=lambda _seconds: False,
    )

    assert solution.challenge_type == challenge_type
    assert solution.token == next(iter(capability["solution"].values()))
    assert transport.calls[0]["payload"] == {
        "clientKey": "FIXTURE_REMOTE_TOKEN",
        "task": capability["task"],
    }
    assert [call["payload"]["taskId"] for call in transport.calls[1:]] == [
        "fixture-remote-task",
        "fixture-remote-task",
    ]
    assert all(not contains_proxy_key(call["payload"]) for call in transport.calls)


def test_remote_tencent_mapping_returns_only_closed_frontend_fields() -> None:
    capability = provider_fixture("2captcha")["capabilities"]["tencent"]
    lifecycle = fixture()["lifecycle"]
    transport = ScriptedTransport(
        [
            lifecycle["create"],
            {"errorId": 0, "status": "ready", "solution": capability["solution"]},
        ]
    )
    provider = RemoteSolverProvider(RemoteSolverConfig.from_mapping(remote_config()), transport)

    solution = provider.solve(
        challenge_from_task(capability["task"], "tencent"),
        token="",
        deadline_seconds=10_000,
        cancel=threading.Event(),
        now=lambda: 1_000,
        wait=lambda _seconds: False,
    )

    assert solution.token == ""
    assert solution.fields == {
        "tencent_captcha_ticket": "FIXTURE_TICKET",
        "tencent_captcha_randstr": "FIXTURE_RANDSTR",
        "tencent_captcha_app_id": "197704874",
    }
    assert "clientKey" not in transport.calls[0]["payload"]


@pytest.mark.parametrize(
    "update",
    [
        {"providerId": "capsolver"},
        {"proxyPolicy": "required"},
        {"proxyPolicy": "optional"},
        {"pollEndpoint": "https://other.fixture.invalid/getTaskResult"},
        {"cancelEndpoint": "https://name@solver.fixture.invalid/cancelTask"},
        {"createEndpoint": "http://solver.fixture.invalid/createTask"},
        {"timeoutMs": 0},
        {"maxPolls": 121},
        {"extra": True},
    ],
)
def test_remote_config_rejects_unverified_provider_proxy_and_unsafe_endpoints(
    update: dict[str, Any],
) -> None:
    with pytest.raises(ValueError):
        RemoteSolverConfig.from_mapping(remote_config(**update))


def test_remote_config_allows_explicit_insecure_loopback_without_implicit_redirects() -> None:
    config = RemoteSolverConfig.from_mapping(
        remote_config(
            createEndpoint="http://127.0.0.1:8080/create",
            pollEndpoint="http://127.0.0.1:8080/poll",
            cancelEndpoint="http://127.0.0.1:8080/cancel",
            allowInsecureHTTP=True,
            tokenInput="",
        )
    )

    assert config.token_input == ""
    assert config.proxy_policy == "providerless"


def test_cancellation_and_post_create_failure_cancel_the_same_remote_task_once() -> None:
    lifecycle = fixture()["lifecycle"]

    cancel = threading.Event()
    cancelled_transport = CancelAfterCreateTransport(
        [lifecycle["create"], lifecycle["cancel"]], cancel
    )
    cancelled_provider = RemoteSolverProvider(
        RemoteSolverConfig.from_mapping(remote_config()), cancelled_transport
    )
    with pytest.raises(RemoteSolverCancelled):
        cancelled_provider.solve(
            ChallengeRequest(
                challenge_type="turnstile",
                website_url="https://fixture-site.invalid/register",
                site_key="fixture-key",
            ),
            token="FIXTURE_REMOTE_TOKEN",
            deadline_seconds=10_000,
            cancel=cancel,
            now=lambda: 1_000,
            wait=lambda _seconds: True,
        )
    assert cancelled_transport.calls[-1]["payload"]["taskId"] == "fixture-remote-task"

    failed_transport = ScriptedTransport(
        [lifecycle["create"], SolverTransportError(), lifecycle["cancel"]]
    )
    failed_provider = RemoteSolverProvider(
        RemoteSolverConfig.from_mapping(remote_config()), failed_transport
    )
    with pytest.raises(RemoteSolverFailure) as captured:
        failed_provider.solve(
            ChallengeRequest(
                challenge_type="turnstile",
                website_url="https://fixture-site.invalid/register",
                site_key="fixture-key",
            ),
            token="FIXTURE_REMOTE_TOKEN",
            deadline_seconds=10_000,
            cancel=threading.Event(),
            now=lambda: 1_000,
            wait=lambda _seconds: False,
        )
    assert captured.value.category == "transient_network"
    assert captured.value.retryable is True
    assert failed_transport.calls[-1]["endpoint"].endswith("/cancelTask")
    assert len([call for call in failed_transport.calls if call["endpoint"].endswith("/cancelTask")]) == 1


def test_processing_timeout_and_typed_remote_errors_cancel_without_provider_text() -> None:
    lifecycle = fixture()["lifecycle"]
    timeout_transport = ScriptedTransport(
        [lifecycle["create"], lifecycle["processing"], lifecycle["cancel"]]
    )
    timeout_provider = RemoteSolverProvider(
        RemoteSolverConfig.from_mapping(remote_config(maxPolls=1)), timeout_transport
    )
    with pytest.raises(RemoteSolverFailure) as timeout:
        timeout_provider.solve(
            ChallengeRequest(
                challenge_type="turnstile",
                website_url="https://fixture-site.invalid/register",
                site_key="fixture-key",
            ),
            token="FIXTURE_REMOTE_TOKEN",
            deadline_seconds=10_000,
            cancel=threading.Event(),
            now=lambda: 1_000,
            wait=lambda _seconds: False,
        )
    assert (timeout.value.category, timeout.value.retryable) == ("transient_network", True)

    unsupported_transport = ScriptedTransport(
        [
            lifecycle["create"],
            {
                "errorId": 1,
                "errorCode": "ERROR_TASK_NOT_SUPPORTED",
                "errorDescription": "PRIVATE_PROVIDER_REASON",
            },
            lifecycle["cancel"],
        ]
    )
    unsupported_provider = RemoteSolverProvider(
        RemoteSolverConfig.from_mapping(remote_config()), unsupported_transport
    )
    with pytest.raises(RemoteSolverFailure) as unsupported:
        unsupported_provider.solve(
            ChallengeRequest(
                challenge_type="turnstile",
                website_url="https://fixture-site.invalid/register",
                site_key="fixture-key",
            ),
            token="FIXTURE_REMOTE_TOKEN",
            deadline_seconds=10_000,
            cancel=threading.Event(),
            now=lambda: 1_000,
            wait=lambda _seconds: False,
        )
    assert unsupported.value.category == "unsupported_capability"
    assert "PRIVATE_PROVIDER_REASON" not in str(unsupported.value)


@pytest.mark.parametrize(
    ("error_code", "category", "retryable"),
    [
        ("ERROR_NO_SLOT_AVAILABLE", "transient_network", True),
        ("ERROR_ZERO_BALANCE", "invalid_config", False),
        ("ERROR_TASK_NOT_SUPPORTED", "unsupported_capability", False),
        ("ERROR_CAPTCHA_UNSOLVABLE", "fatal", False),
        ("ERROR_UNRECOGNIZED_FIXTURE", "fatal", False),
    ],
)
def test_create_error_codes_map_to_closed_categories_without_fallback(
    error_code: str,
    category: str,
    retryable: bool,
) -> None:
    transport = ScriptedTransport(
        [
            {
                "errorId": 1,
                "errorCode": error_code,
                "errorDescription": "PRIVATE_PROVIDER_REASON",
            }
        ]
    )
    provider = RemoteSolverProvider(RemoteSolverConfig.from_mapping(remote_config()), transport)

    with pytest.raises(RemoteSolverFailure) as captured:
        provider.solve(
            ChallengeRequest(
                challenge_type="turnstile",
                website_url="https://fixture-site.invalid/register",
                site_key="fixture-key",
            ),
            token="FIXTURE_REMOTE_TOKEN",
            deadline_seconds=10_000,
            cancel=threading.Event(),
            now=lambda: 1_000,
            wait=lambda _seconds: False,
        )

    assert (captured.value.category, captured.value.retryable) == (category, retryable)
    assert "PRIVATE_PROVIDER_REASON" not in str(captured.value)
    assert [call["endpoint"] for call in transport.calls] == [
        "https://solver.fixture.invalid/createTask"
    ]


def test_curl_transport_disables_redirects_and_bounds_status_and_body() -> None:
    session = FakeCurlSession(FakeResponse({"errorId": 0, "taskId": "fixture-task"}))
    transport = CurlCffiSolverTransport(session=session, impersonate="chrome131")

    response = transport.post(
        "https://solver.fixture.invalid/createTask",
        {"task": {"type": "TurnstileTaskProxyless"}},
        timeout_seconds=3.0,
        max_response_bytes=1024,
    )

    assert response["taskId"] == "fixture-task"
    assert session.calls == [
        {
            "endpoint": "https://solver.fixture.invalid/createTask",
            "json": {"task": {"type": "TurnstileTaskProxyless"}},
            "timeout": 3.0,
            "allow_redirects": False,
            "impersonate": "chrome131",
        }
    ]

    for response in [
        FakeResponse({}, status_code=302),
        FakeResponse({}, raw=b"x" * 1025),
        FakeResponse({}, raw=b"not-json"),
    ]:
        guarded = CurlCffiSolverTransport(session=FakeCurlSession(response))
        with pytest.raises((SolverTransportError, SolverRemoteShapeError)):
            guarded.post(
                "https://solver.fixture.invalid/createTask",
                {},
                timeout_seconds=1.0,
                max_response_bytes=1024,
            )


def test_live_worker_task_writes_solution_only_to_owner_only_artifact(tmp_path: Path) -> None:
    lifecycle = fixture()["lifecycle"]
    solution_value = "FIXTURE_REMOTE_CHALLENGE_SOLUTION"
    transport = ScriptedTransport(
        [
            lifecycle["create"],
            {"errorId": 0, "status": "ready", "solution": {"token": solution_value}},
        ]
    )
    request = {
        "schemaVersion": "v1",
        "protocolVersion": "keypool.worker/v1",
        "jobId": "job-remote-challenge",
        "attemptId": "attempt-remote-challenge",
        "taskType": "challenge.solve",
        "deadline": (datetime.now(timezone.utc) + timedelta(seconds=60))
        .isoformat()
        .replace("+00:00", "Z"),
        "runDirectory": str(tmp_path),
        "config": {
            "mode": "live",
            "provider": remote_config(),
            "challenge": {
                "schemaVersion": "v1",
                "type": "turnstile",
                "websiteURL": "https://fixture-site.invalid/register",
                "siteKey": "fixture-key",
            },
        },
        "transientSecrets": {"solver.token": "FIXTURE_REMOTE_TOKEN"},
        "leases": [],
    }

    result = execute_challenge(request, threading.Event(), transport=transport)

    assert result["status"] == "succeeded"
    output = result["outputs"][0]
    assert output["challengeType"] == "turnstile"
    solution_path = Path(output["tokenRef"].removeprefix("file://"))
    assert solution_path.read_text(encoding="utf-8").strip() == solution_value
    assert solution_path.stat().st_mode & 0o777 == 0o600
    encoded = json.dumps(result)
    assert solution_value not in encoded
    assert "fixture-remote-task" not in encoded


def test_live_worker_task_maps_remote_failure_without_provider_text(tmp_path: Path) -> None:
    lifecycle = fixture()["lifecycle"]
    transport = ScriptedTransport(
        [
            lifecycle["create"],
            {
                "errorId": 1,
                "errorCode": "ERROR_NO_SLOT_AVAILABLE",
                "errorDescription": "PRIVATE_PROVIDER_REASON",
            },
            lifecycle["cancel"],
        ]
    )
    request = {
        "schemaVersion": "v1",
        "protocolVersion": "keypool.worker/v1",
        "jobId": "job-remote-failure",
        "attemptId": "attempt-remote-failure",
        "taskType": "challenge.solve",
        "deadline": (datetime.now(timezone.utc) + timedelta(seconds=60))
        .isoformat()
        .replace("+00:00", "Z"),
        "runDirectory": str(tmp_path),
        "config": {
            "mode": "live",
            "provider": remote_config(),
            "challenge": {
                "schemaVersion": "v1",
                "type": "turnstile",
                "websiteURL": "https://fixture-site.invalid/register",
                "siteKey": "fixture-key",
            },
        },
        "transientSecrets": {"solver.token": "FIXTURE_REMOTE_TOKEN"},
        "leases": [],
    }

    result = execute_challenge(request, threading.Event(), transport=transport)

    assert result["status"] == "failed"
    assert result["error"]["category"] == "transient_network"
    assert result["error"]["retryable"] is True
    assert result["retry"]["recommended"] is True
    assert "PRIVATE_PROVIDER_REASON" not in json.dumps(result)
