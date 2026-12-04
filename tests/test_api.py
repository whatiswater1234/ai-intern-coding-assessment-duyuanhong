import io
import json
import os
import queue
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import zipfile
from contextlib import contextmanager
from http.client import HTTPConnection
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit
from uuid import uuid4

from task_service.api import TaskHTTPServer
from task_service.service import PRESETS, ROOT, Settings, open_service
from task_service.storage import TERMINAL


@contextmanager
def running_api(settings):
    with open_service(settings) as service, TaskHTTPServer(("127.0.0.1", 0), service) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            thread.join()


def request(port, method, path, body=None, headers=None):
    if isinstance(body, dict):
        body = json.dumps(body).encode("utf-8")
        headers = {"Content-Type": "application/json", **(headers or {})}
    connection = HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        connection.request(method, path, body, headers or {})
        response = connection.getresponse()
        content = response.read()
        if response.headers.get_content_type() == "application/json":
            content = json.loads(content)
        return response.status, response.headers, content
    finally:
        connection.close()


class APIIntegration(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.data = Path(temp.name) / "state"

    def submit(self, port, source, kind, timeout=15):
        code, headers, task = request(port, "POST", "/tasks", {
            "source": source, "task_type": kind, "timeout_seconds": timeout,
        })
        self.assertEqual(code, 202, task)
        self.assertEqual(task["status"], "queued")
        self.assertIsNone(task["started_at"])
        self.assertEqual(headers["Location"], f"/tasks/{task['id']}")
        return headers["Location"]

    def task(self, port, path):
        code, _, data = request(port, "GET", path)
        self.assertEqual(code, 200, data)
        return data

    def wait_for(self, port, path, predicate):
        until = time.monotonic() + 8
        while True:
            snapshot = self.task(port, path)
            if predicate(snapshot):
                return snapshot
            if time.monotonic() >= until:
                self.fail(f"Timed out polling {path}: {snapshot!r}")
            time.sleep(0.03)

    def final(self, port, path, status, exit_code, error=None):
        task = self.wait_for(port, path, lambda value: value["status"] in TERMINAL)
        self.assertEqual((task["status"], task["exit_code"], task["error"]),
                         (status, exit_code, error))
        self.assertIsNotNone(task["finished_at"])
        self.assertLessEqual(task["created_at"], task["finished_at"])
        if task["started_at"] is not None:
            self.assertLessEqual(task["started_at"], task["finished_at"])
        return task

    def slow_started(self, port):
        slow = self.submit(port, "slow", "test")
        self.wait_for(port, slow + "/logs", lambda logs: "slow fixture is running" in logs["text"])
        self.assertEqual(self.task(port, slow)["status"], "running")
        return slow

    def test_test_success_failed_report_and_log_streams(self):
        with running_api(Settings(self.data)) as port:
            self.assertEqual(self.task(port, "/healthz"), {"status": "ok"})
            sample = self.submit(port, "sample", "test")
            failure = self.submit(port, "failing", "test")
            self.assertIsNotNone(self.final(port, sample, "succeeded", 0)["started_at"])
            self.final(port, failure, "failed", 1, "process_exit_nonzero")
            logs = self.task(port, sample + "/logs")
            self.assertIn("standard output is captured", logs["text"])
            self.assertIn("Ran 2 tests", logs["text"])  # unittest writes to stderr
            self.assertFalse(logs["truncated"])
            self.assertIn("intentional assertion failure", self.task(port, failure + "/logs")["text"])
            for path, passed in ((sample, True), (failure, False)):
                artifacts = self.task(port, path + "/artifacts")
                [item] = artifacts["artifacts"]
                self.assertEqual(item["name"], "test-report.json")
                self.assertGreater(item["size_bytes"], 0)
                code, headers, report = request(port, "GET", item["download_url"])
                self.assertEqual(code, 200)
                self.assertIn("attachment", headers["Content-Disposition"])
                self.assertEqual(report["passed"], passed)
                self.assertEqual(report["failures"], 0 if passed else 1)
            self.assertEqual(list((self.data / "workspaces").iterdir()), [])

    def test_lint_and_build(self):
        with running_api(Settings(self.data)) as port:
            lint = self.submit(port, "sample", "lint")
            build = self.submit(port, "sample", "build")
            self.final(port, lint, "succeeded", 0)
            self.final(port, build, "succeeded", 0)
            self.assertIn("0 issues", self.task(port, lint + "/logs")["text"])
            self.assertEqual(self.task(port, lint + "/artifacts")["artifacts"], [])
            [item] = self.task(port, build + "/artifacts")["artifacts"]
            status, _, content = request(port, "GET", item["download_url"])
            self.assertEqual(status, 200)
            self.assertEqual(len(content), item["size_bytes"])
            with zipfile.ZipFile(io.BytesIO(content)) as archive:
                self.assertEqual(archive.namelist(), ["calculator.py", "tests/test_calculator.py"])
                self.assertIn(b"def add", archive.read("calculator.py"))

    def test_parallel_running_live_logs_and_cancel(self):
        with running_api(Settings(self.data, workers=2)) as port:
            first = self.slow_started(port)
            second = self.slow_started(port)
            self.assertEqual(self.task(port, first)["status"], "running")
            self.assertEqual(self.task(port, second + "/artifacts")["artifacts"], [])
            self.assertEqual(request(port, "GET", second + "/artifacts/test-report.json")[0], 404)
            code, _, pending = request(port, "POST", first + "/cancel")
            self.assertEqual(code, 202)
            self.assertTrue(pending["cancel_requested"])
            cancelled = self.final(port, first, "cancelled", None, "cancelled_by_user")
            self.assertEqual(request(port, "POST", first + "/cancel")[2], cancelled)
            self.assertEqual(self.task(port, second)["status"], "running")
            request(port, "POST", second + "/cancel")
            self.final(port, second, "cancelled", None, "cancelled_by_user")
            self.assertEqual(list((self.data / "workspaces").iterdir()), [])

    def test_queue_capacity_and_cancel_queued(self):
        with running_api(Settings(self.data, workers=1, max_queued=1)) as port:
            first = self.slow_started(port)
            queued = self.submit(port, "sample", "test")
            code, headers, _ = request(port, "POST", "/tasks", {"source": "sample", "task_type": "lint"})
            self.assertEqual((code, headers["Retry-After"]), (429, "1"))
            code, _, cancelled = request(port, "POST", queued + "/cancel")
            self.assertEqual((code, cancelled["status"]), (200, "cancelled"))
            self.assertIsNone(cancelled["started_at"])
            self.assertEqual(self.task(port, queued + "/logs")["size_bytes"], 0)
            next_task = self.submit(port, "sample", "lint")
            request(port, "POST", first + "/cancel")
            self.final(port, next_task, "succeeded", 0)

    def test_timeout_and_cleanup(self):
        with running_api(Settings(self.data)) as port:
            path = self.submit(port, "slow", "test", timeout=1)
            self.final(port, path, "timeout", None, "deadline_exceeded")
            self.assertEqual(self.task(port, path + "/artifacts")["artifacts"], [])
            self.assertEqual(list((self.data / "workspaces").iterdir()), [])

    def test_large_output_is_drained_and_truncated_by_bytes(self):
        source = self.data.parent / "noisy"
        (source / "tests").mkdir(parents=True)
        (source / "tests" / "test_noisy.py").write_text(
            "import sys, unittest\n"
            "class Noisy(unittest.TestCase):\n"
            "    def test_output(self):\n"
            "        print('λ' * 500000, file=sys.stderr, flush=True)\n",
            encoding="utf-8",
        )
        with patch.dict(PRESETS, {"noisy": source}), running_api(
            Settings(self.data, max_log_bytes=113)
        ) as port:
            path = self.submit(port, "noisy", "test")
            self.final(port, path, "succeeded", 0)
            log = self.task(port, path + "/logs")
            self.assertTrue(log["truncated"])
            self.assertEqual(log["size_bytes"], log["max_bytes"])
            self.assertEqual(log["size_bytes"], 113)

    def test_artifact_limit(self):
        with running_api(Settings(self.data, max_artifact_bytes=16)) as port:
            path = self.submit(port, "sample", "build")
            self.final(port, path, "failed", 0, "artifact_too_large")
            self.assertEqual(self.task(port, path + "/artifacts")["artifacts"], [])

    def test_path_and_request_validation(self):
        with running_api(Settings(self.data)) as port:
            valid = {"source": "sample", "task_type": "test"}
            for invalid in (
                {"source": "../sample"}, {"source": ["sample"]}, {"source": "https://example.com"},
                {"task_type": "test; echo no"}, {"timeout_seconds": True}, {"timeout_seconds": 0},
                {"timeout_seconds": 121}, {"timeout_seconds": "2"}, {"command": "echo no"},
            ):
                with self.subTest(invalid=invalid):
                    self.assertEqual(request(port, "POST", "/tasks", {**valid, **invalid})[0], 422)
            json_headers = {"Content-Type": "application/json"}
            self.assertEqual(request(port, "POST", "/tasks", b"{bad", json_headers)[0], 400)
            self.assertEqual(request(port, "POST", "/tasks", b"x" * 4097, json_headers)[0], 413)
            self.assertEqual(request(port, "POST", "/tasks", b"no-hdr")[0], 415)
            self.assertEqual(request(port, "GET", "/tasks")[0], 405)
            self.assertEqual(request(port, "GET", "/healthz", headers={"Host": "example.com"})[0], 400)
            unknown = f"/tasks/{uuid4()}"
            for suffix in ("", "/logs", "/artifacts", "/artifacts/dist.zip"):
                self.assertEqual(request(port, "GET", unknown + suffix)[0], 404)
            self.assertEqual(request(port, "POST", unknown + "/cancel")[0], 404)
            self.assertEqual(request(port, "GET", "/tasks/not-a-uuid")[0], 422)
            path = self.submit(port, "sample", "build")
            self.final(port, path, "succeeded", 0)
            self.assertEqual(request(port, "GET", path + "/artifacts/%2e%2e%2fexit_code")[0], 404)

    def test_graceful_shutdown_and_exclusive_data_directory(self):
        config = Settings(self.data, workers=1)
        with running_api(config) as port:
            running = self.slow_started(port)
            queued = self.submit(port, "sample", "test")
            with self.assertRaisesRegex(RuntimeError, "already in use"):
                with open_service(config):
                    self.fail("Opened the same data directory twice")
        with running_api(config) as port:
            for path in (running, queued):
                self.final(port, path, "failed", None, "service_shutdown")
            self.assertEqual(list((self.data / "workspaces").iterdir()), [])

    def test_killed_service_recovers_tasks_logs_and_artifacts(self):
        settings = Settings(self.data, workers=1)
        with subprocess.Popen(
            [sys.executable, "-m", "task_service", "--port", "0"], cwd=ROOT, stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            env={**os.environ, "TASK_DATA_DIR": str(self.data), "TASK_WORKERS": "1"},
        ) as owner:
            ready = queue.Queue()
            reader = threading.Thread(target=lambda: ready.put(owner.stdout.readline()), daemon=True)
            reader.start()
            try:
                address = ready.get(timeout=8).strip()
                self.assertTrue(address.startswith("http://127.0.0.1:"), address)
                port = urlsplit(address).port
                completed = self.submit(port, "sample", "build")
                self.final(port, completed, "succeeded", 0)
                running = self.slow_started(port)
                queued = self.submit(port, "sample", "test")
                self.assertTrue(list((self.data / "workspaces").iterdir()))
            finally:
                owner.kill()
                owner.wait(timeout=5)
                reader.join(timeout=5)
        with running_api(settings) as port:
            self.final(port, running, "failed", None, "service_restarted")
            self.assertIsNone(self.final(port, queued, "failed", None, "service_restarted")["started_at"])
            self.assertIn("slow fixture is running", self.task(port, running + "/logs")["text"])
            self.assertEqual(self.final(port, completed, "succeeded", 0)["status"], "succeeded")
            self.assertEqual(request(port, "GET", completed + "/artifacts/dist.zip")[0], 200)
            self.assertEqual(list((self.data / "workspaces").iterdir()), [])
