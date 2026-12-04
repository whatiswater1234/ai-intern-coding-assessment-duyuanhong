"""Start an isolated local instance and exercise the public API over HTTP."""

import io
import json
import os
import subprocess
import sys
import time
import zipfile
from pathlib import Path
from queue import Queue
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.request import ProxyHandler, Request, build_opener


ROOT = Path(__file__).resolve().parent.parent
TERMINAL = {"succeeded", "failed", "cancelled", "timeout"}
HTTP = build_opener(ProxyHandler({}))


def expect(condition, message):
    if not condition:
        raise RuntimeError(message)


def call(base, path, *, method="GET", body=None, expected=200):
    data = None if body is None else json.dumps(body).encode("utf-8")
    headers = {"Content-Type": "application/json"} if data is not None else {}
    with HTTP.open(Request(base + path, data=data, method=method, headers=headers), timeout=5) as res:
        expect(res.status == expected, f"{method} {path}: expected HTTP {expected}, got {res.status}")
        return json.load(res) if res.headers.get_content_type() == "application/json" else res.read()


def poll(read, predicate):
    deadline = time.monotonic() + 8
    while True:
        value = read()
        if predicate(value):
            return value
        expect(time.monotonic() < deadline, f"Polling failed: {value!r}")
        time.sleep(0.06)


def submit(base, source, kind, timeout=15):
    task = call(base, "/tasks", method="POST", expected=202, body={
        "source": source, "task_type": kind, "timeout_seconds": timeout,
    })
    return f"/tasks/{task['id']}"


def done(base, task, expected):
    result = poll(lambda: call(base, task), lambda job: job["status"] in TERMINAL)
    expect(result["status"] == expected, f"Expected {expected}, got {result}")
    print(f"  {result['status']} exit_code={result['exit_code']} error={result['error']}")
    return result


def download_one(base, job):
    artifacts = call(base, job + "/artifacts")["artifacts"]
    expect(len(artifacts) == 1, f"Expected one artifact, got {artifacts}")
    return call(base, artifacts[0]["download_url"])


def demo(base, data_dir):
    expect(call(base, "/healthz")["status"] == "ok", "Service is not healthy")
    print(f"Local service: {base}")
    print("1. Successful test")
    success = submit(base, "sample", "test")
    done(base, success, "succeeded")
    print("  report:", download_one(base, success))
    logs = call(base, success + "/logs")["text"]
    expect("standard output is captured" in logs and "Ran 2 tests" in logs, "Missing stdout/stderr")
    print("  stdout and stderr are both present")

    print("2. Failed test")
    failure = submit(base, "failing", "test")
    done(base, failure, "failed")
    expect(download_one(base, failure)["failures"] == 1, "Missing failed test report")
    log = call(base, failure + "/logs")["text"]
    print(" ", next(line for line in log.splitlines() if "intentional assertion failure" in line))

    print("3. Read live logs, then cancel a running task")
    slow = submit(base, "slow", "test")
    poll(lambda: call(base, slow + "/logs"), lambda log: "slow fixture is running" in log["text"])
    expect(call(base, slow)["status"] == "running", "Task was expected to be running")
    print("  live log: slow fixture is running")
    requested = call(base, slow + "/cancel", method="POST", expected=202)
    expect(requested["cancel_requested"], "Cancellation was not recorded")
    cancelled = done(base, slow, "cancelled")
    expect(call(base, slow + "/cancel", method="POST") == cancelled, "Cancellation is not idempotent")

    print("4. Time out a second task")
    done(base, submit(base, "slow", "test", timeout=1), "timeout")

    print("5. Download and inspect a build artifact")
    build = submit(base, "sample", "build")
    done(base, build, "succeeded")
    with zipfile.ZipFile(io.BytesIO(download_one(base, build))) as archive:
        expect("calculator.py" in archive.namelist(), "ZIP is missing calculator.py")
        print("  dist.zip:", ", ".join(archive.namelist()))
    expect(not any((data_dir / "workspaces").iterdir()), "Temporary workspace was not cleaned")
    print("Demo passed; all temporary workspaces were cleaned.")


def main():
    with TemporaryDirectory(prefix="task-service-demo-") as temp:
        data_dir = Path(temp)
        with subprocess.Popen(
            [sys.executable, "-m", "task_service", "--port", "0"], cwd=ROOT, stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            env={**os.environ, "TASK_DATA_DIR": str(data_dir), "TASK_WORKERS": "2"},
        ) as service:
            lines = Queue()
            reader = Thread(target=lambda: lines.put(service.stdout.readline().strip()), daemon=True)
            reader.start()
            try:
                base = lines.get(timeout=8)
                expect(base.startswith("http://127.0.0.1:"), f"Service failed to start: {base!r}")
                demo(base, data_dir)
            finally:
                if service.poll() is None:
                    service.kill()
                service.wait(timeout=5)
                reader.join(timeout=5)


if __name__ == "__main__":
    main()
