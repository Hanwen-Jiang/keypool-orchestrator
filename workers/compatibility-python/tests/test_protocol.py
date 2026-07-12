from __future__ import annotations

import json
import os
from pathlib import Path
import queue
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from typing import Any


PROTOCOL = "keypool.worker/v1"
PACKAGE_ROOT = Path(__file__).resolve().parents[1]


class WorkerProcess:
    def __init__(self, env_overrides: dict[str, str] | None = None) -> None:
        env = os.environ.copy()
        env["PYTHONPATH"] = str(PACKAGE_ROOT / "src")
        env["KEYPOOL_ENABLE_LIVE_WORKERS"] = "0"
        env.update(env_overrides or {})
        self.process = subprocess.Popen(
            [sys.executable, "-m", "keypool_compat.worker"],
            cwd=PACKAGE_ROOT,
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            bufsize=1,
        )
        self.messages: queue.Queue[dict[str, Any] | BaseException | None] = queue.Queue()
        self.reader = threading.Thread(target=self._read_stdout, daemon=True)
        self.reader.start()

    def _read_stdout(self) -> None:
        assert self.process.stdout is not None
        try:
            for line in self.process.stdout:
                if line.strip():
                    self.messages.put(json.loads(line))
        except BaseException as exc:  # pragma: no cover - surfaced by next_message
            self.messages.put(exc)
        finally:
            self.messages.put(None)

    def send(self, message: dict[str, Any]) -> None:
        assert self.process.stdin is not None
        self.process.stdin.write(json.dumps(message, separators=(",", ":")) + "\n")
        self.process.stdin.flush()

    def next_message(self) -> dict[str, Any]:
        try:
            item = self.messages.get(timeout=1.5)
        except queue.Empty as exc:
            raise AssertionError("timed out waiting for worker message") from exc
        if isinstance(item, BaseException):
            raise AssertionError(f"worker output reader failed: {item}") from item
        if item is None:
            stderr = self.process.stderr.read() if self.process.stderr is not None else ""
            raise AssertionError(
                f"worker exited before message: code={self.process.poll()} stderr={stderr}"
            )
        return item

    def stop(self) -> str:
        assert self.process.stdin is not None
        self.process.stdin.close()
        code = self.process.wait(timeout=2)
        stderr = self.process.stderr.read() if self.process.stderr is not None else ""
        self.reader.join(timeout=2)
        self._close_output_pipes()
        if code != 0:
            raise AssertionError(f"worker exit={code} stderr={stderr}")
        return stderr

    def terminate(self) -> None:
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=2)
        if self.process.stdin is not None and not self.process.stdin.closed:
            self.process.stdin.close()
        self.reader.join(timeout=2)
        self._close_output_pipes()

    def _close_output_pipes(self) -> None:
        if self.process.stdout is not None and not self.process.stdout.closed:
            self.process.stdout.close()
        if self.process.stderr is not None and not self.process.stderr.closed:
            self.process.stderr.close()


def initialize_request(request_id: int = 1) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "initialize",
        "params": {
            "protocolVersions": [PROTOCOL],
            "controller": {"id": "python-test", "version": "0.1.0"},
            "maxFrameBytes": 4 * 1024 * 1024,
        },
    }


def job_request(
    *, job_id: str, attempt_id: str, delay_ms: int = 0, secret: str = ""
) -> dict[str, Any]:
    return {
        "schemaVersion": "v1",
        "protocolVersion": PROTOCOL,
        "jobId": job_id,
        "attemptId": attempt_id,
        "taskType": "hello.echo",
        "deadline": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 60)),
        "runDirectory": f"/run/keypool/jobs/{job_id}",
        "config": {
            "mode": "fixture",
            "message": f"visible {secret}",
            "delayMs": delay_ms,
        },
        "transientSecrets": {"fixture": secret} if secret else {},
        "leases": [],
    }


def mail_task_request(run_directory: str) -> tuple[dict[str, Any], str]:
    fixture_path = (
        PACKAGE_ROOT.parents[1] / "testdata" / "fixtures" / "mail" / "otp-messages.json"
    )
    fixture = json.loads(fixture_path.read_text(encoding="utf-8"))
    address = fixture["address"]["address"]
    request = {
        "schemaVersion": "v1",
        "protocolVersion": PROTOCOL,
        "jobId": "job-python-mail-otp",
        "attemptId": "attempt-python-mail-otp",
        "taskType": "mail.otp.poll",
        "deadline": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 60)),
        "runDirectory": run_directory,
        "config": {
            "mode": "fixture",
            "phase": "poll",
            "identityRef": "identity-python-mail-otp",
            "purpose": "site-registration",
            "snapshotResourceId": "snapshot-python-mail-otp",
            "messageSource": "mail-api",
            "address": {
                "resourceId": fixture["address"]["resourceId"],
                "addressSecret": "fixture.mail.address",
            },
            "site": fixture["site"],
            "snapshot": {
                "resourceId": "snapshot-python-mail-otp",
                "mailboxResourceId": fixture["address"]["resourceId"],
                "identityRef": "identity-python-mail-otp",
                "purpose": "site-registration",
                "messageIds": ["message-old"],
                "capturedAt": fixture["site"]["requestedAfter"],
            },
            "fixture": {
                "apiMapping": fixture["apiMapping"],
                "messages": fixture["after"],
            },
        },
        "transientSecrets": {"fixture.mail.address": address},
        "leases": [
            {
                "leaseId": "lease-mailbox-fixture",
                "resourceType": "mailbox",
                "resourceId": "mailbox-fixture",
                "expiresAt": time.strftime(
                    "%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 60)
                ),
            }
        ],
    }
    return request, address


class ProtocolTest(unittest.TestCase):
    def setUp(self) -> None:
        self.worker = WorkerProcess()

    def tearDown(self) -> None:
        self.worker.terminate()

    def test_negotiation_execution_order_and_redaction(self) -> None:
        self.worker.send({"jsonrpc": "2.0", "id": 1, "method": "health", "params": {}})
        self.assertEqual(self.worker.next_message()["error"]["code"], -32002)
        self.worker.send(initialize_request(2))
        initialized = self.worker.next_message()["result"]
        self.assertEqual(initialized["protocolVersion"], PROTOCOL)
        self.assertEqual(initialized["manifest"]["workerId"], "compatibility-python")

        self.worker.send({"jsonrpc": "2.0", "id": 3, "method": "health", "params": {}})
        self.assertEqual(self.worker.next_message()["result"]["status"], "healthy")
        self.worker.send(
            {"jsonrpc": "2.0", "id": 4, "method": "capabilities", "params": {}}
        )
        self.assertEqual(
            self.worker.next_message()["result"]["capabilities"][0]["name"], "hello.echo"
        )

        secret = "CONTRACT_PYTHON_SECRET_VALUE"
        self.worker.send(
            {
                "jsonrpc": "2.0",
                "id": 5,
                "method": "execute",
                "params": job_request(
                    job_id="job-python-001", attempt_id="attempt-python-001", secret=secret
                ),
            }
        )
        ack = self.worker.next_message()
        event = self.worker.next_message()
        result = self.worker.next_message()
        self.assertEqual(ack["id"], 5)
        self.assertTrue(ack["result"]["accepted"])
        self.assertEqual(event["method"], "event")
        self.assertEqual(event["params"]["sequence"], 1)
        self.assertEqual(result["method"], "result")
        self.assertEqual(result["params"]["status"], "succeeded")
        self.assertEqual(result["params"]["outputs"][0]["message"], "visible [REDACTED]")
        self.assertNotIn(secret, json.dumps([event, result]))

        stderr = self.worker.stop()
        self.assertNotIn(secret, stderr)

    def test_cancel_while_execution_is_active(self) -> None:
        self.worker.send(initialize_request())
        self.worker.next_message()
        self.worker.send(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "execute",
                "params": job_request(
                    job_id="job-python-cancel",
                    attempt_id="attempt-python-cancel",
                    delay_ms=500,
                ),
            }
        )
        self.assertTrue(self.worker.next_message()["result"]["accepted"])
        self.assertEqual(self.worker.next_message()["method"], "event")
        self.worker.send(
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "cancel",
                "params": {
                    "attemptId": "attempt-python-cancel",
                    "reason": "fixture cancellation",
                },
            }
        )
        cancel = self.worker.next_message()
        result = self.worker.next_message()
        self.assertEqual(cancel["id"], 3)
        self.assertTrue(cancel["result"]["accepted"])
        self.assertEqual(result["method"], "result")
        self.assertEqual(result["params"]["status"], "cancelled")
        self.worker.stop()

    def test_fixture_mail_task_is_advertised_and_executes_over_stdio(self) -> None:
        self.worker.send(initialize_request())
        initialized = self.worker.next_message()["result"]
        names = {
            capability["name"] for capability in initialized["manifest"]["capabilities"]
        }
        self.assertIn("mail.otp.poll", names)

        with tempfile.TemporaryDirectory(prefix="keypool-python-mail-") as run_directory:
            request, address = mail_task_request(run_directory)
            self.worker.send(
                {"jsonrpc": "2.0", "id": 2, "method": "execute", "params": request}
            )
            acknowledgement = self.worker.next_message()
            event = self.worker.next_message()
            result = self.worker.next_message()

            self.assertTrue(acknowledgement["result"]["accepted"])
            self.assertEqual(event["method"], "event")
            self.assertEqual(event["params"]["stage"], "mail.otp.poll.running")
            self.assertEqual(result["method"], "result")
            self.assertEqual(result["params"]["status"], "succeeded")
            encoded = json.dumps(result)
            self.assertNotIn("F1X2T3", encoded)
            self.assertNotIn(address, encoded)
            value_ref = result["params"]["outputs"][0]["valueRef"]
            self.assertTrue(Path(value_ref.removeprefix("file://")).is_file())

        self.worker.stop()

    def test_fixture_adapter_tasks_are_advertised_and_site_inspection_executes(self) -> None:
        self.worker.send(initialize_request())
        initialized = self.worker.next_message()["result"]
        names = {
            capability["name"] for capability in initialized["manifest"]["capabilities"]
        }
        self.assertTrue(
            {"challenge.solve", "site.inspect", "site.family.execute"}.issubset(names)
        )
        fixture_path = (
            PACKAGE_ROOT.parents[1]
            / "testdata"
            / "fixtures"
            / "sites"
            / "discovery.json"
        )
        fixture = json.loads(fixture_path.read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory(prefix="keypool-python-inspect-") as run_directory:
            request = {
                "schemaVersion": "v1",
                "protocolVersion": PROTOCOL,
                "jobId": "job-python-site-inspect",
                "attemptId": "attempt-python-site-inspect",
                "taskType": "site.inspect",
                "deadline": time.strftime(
                    "%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 60)
                ),
                "runDirectory": run_directory,
                "config": {"mode": "fixture", **fixture},
                "transientSecrets": {},
                "leases": [],
            }
            self.worker.send(
                {"jsonrpc": "2.0", "id": 2, "method": "execute", "params": request}
            )
            self.assertTrue(self.worker.next_message()["result"]["accepted"])
            self.assertEqual(self.worker.next_message()["method"], "event")
            result = self.worker.next_message()
            self.assertEqual(result["method"], "result")
            self.assertEqual(result["params"]["status"], "succeeded")
            inspection = result["params"]["outputs"][0]["inspection"]
            self.assertEqual(inspection["panelFamily"], "new-api")
            self.assertFalse(inspection["proposalVerified"])

        self.worker.stop()

    def test_request_mode_is_required_and_must_be_advertised(self) -> None:
        self.worker.send(initialize_request())
        self.worker.next_message()

        missing = job_request(job_id="job-mode-missing", attempt_id="attempt-mode-missing")
        del missing["config"]["mode"]
        self.worker.send({"jsonrpc": "2.0", "id": 2, "method": "execute", "params": missing})
        self.assertEqual(self.worker.next_message()["error"]["code"], -32005)

        unsupported = job_request(
            job_id="job-mode-unsupported", attempt_id="attempt-mode-unsupported"
        )
        unsupported["config"]["mode"] = "live"
        self.worker.send(
            {"jsonrpc": "2.0", "id": 3, "method": "execute", "params": unsupported}
        )
        self.assertEqual(self.worker.next_message()["error"]["code"], -32004)
        self.worker.stop()

    def test_live_mail_mode_rejects_fixture_fields_before_acceptance(self) -> None:
        self.worker.terminate()
        self.worker = WorkerProcess({"KEYPOOL_ENABLE_LIVE_WORKERS": "1"})
        self.worker.send(initialize_request())
        initialized = self.worker.next_message()["result"]
        capabilities = {
            item["name"]: item["modes"] for item in initialized["manifest"]["capabilities"]
        }
        self.assertEqual(capabilities["mail.otp.poll"], ["fixture", "live"])

        with tempfile.TemporaryDirectory(prefix="keypool-python-live-mail-") as run_directory:
            request, _address = mail_task_request(run_directory)
            request["config"]["mode"] = "live"
            self.worker.send(
                {"jsonrpc": "2.0", "id": 2, "method": "execute", "params": request}
            )
            response = self.worker.next_message()
            self.assertEqual(response["error"]["code"], -32005)
        self.worker.stop()

    def test_live_challenge_mode_rejects_fixture_provider_before_acceptance(self) -> None:
        self.worker.terminate()
        self.worker = WorkerProcess({"KEYPOOL_ENABLE_LIVE_WORKERS": "1"})
        self.worker.send(initialize_request())
        initialized = self.worker.next_message()["result"]
        capabilities = {
            item["name"]: item["modes"] for item in initialized["manifest"]["capabilities"]
        }
        self.assertEqual(capabilities["challenge.solve"], ["fixture", "live"])

        request = job_request(
            job_id="job-live-challenge-gate",
            attempt_id="attempt-live-challenge-gate",
        )
        request["taskType"] = "challenge.solve"
        request["config"] = {
            "mode": "live",
            "providerId": "2captcha",
            "providerFixture": {},
            "challenge": {},
        }
        self.worker.send(
            {"jsonrpc": "2.0", "id": 2, "method": "execute", "params": request}
        )
        response = self.worker.next_message()
        self.assertEqual(response["error"]["code"], -32005)
        self.worker.stop()


if __name__ == "__main__":
    unittest.main()
