import argparse
import json
import logging
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import BoundedSemaphore
from urllib.parse import urlsplit
from uuid import UUID

from .service import ARTIFACT_NAMES, PRESETS, Settings, open_service


LOG = logging.getLogger(__name__)
TASK_PATH = re.compile(r"/tasks/([^/]+)(?:/(logs|cancel|artifacts)(?:/([^/]+))?)?")
TASK_TYPES = {"lint", "test", "build"}
ARTIFACT_CONTENT_TYPES = {"test-report.json": "application/json", "dist.zip": "application/zip"}
MAX_BODY = 4096


class APIError(Exception):
    def __init__(self, status, message, headers=None):
        super().__init__(message)
        self.status = status
        self.headers = headers


def require_task(task):
    if task is None:
        raise APIError(404, "Task not found")
    return task


def parse_task(payload):
    if not isinstance(payload, dict) or set(payload) - {"source", "task_type", "timeout_seconds"}:
        raise APIError(422, "Expected only source, task_type and optional timeout_seconds")
    source, kind = payload.get("source"), payload.get("task_type")
    timeout = payload.get("timeout_seconds", 15)
    if not isinstance(source, str) or source not in PRESETS:
        raise APIError(422, f"source must be one of: {', '.join(PRESETS)}")
    if not isinstance(kind, str) or kind not in TASK_TYPES:
        raise APIError(422, "task_type must be one of: lint, test, build")
    if type(timeout) is not int or not 1 <= timeout <= 120:
        raise APIError(422, "timeout_seconds must be an integer between 1 and 120")
    return source, kind, timeout


class TaskHTTPServer(ThreadingHTTPServer):
    request_queue_size = 32
    daemon_threads = False  # Join HTTP handlers before closing the task service / SQLite.

    def __init__(self, address, service):
        self.service = service
        self.slots = BoundedSemaphore(32)
        super().__init__(address, TaskHandler)

    def process_request(self, request, client_address):
        request.settimeout(3)
        if not self.slots.acquire(blocking=False):
            try:
                body = b'{"detail":"HTTP server is busy"}'
                request.sendall(b"HTTP/1.0 503 Service Unavailable\r\n"
                                b"Content-Type: application/json\r\nRetry-After: 1\r\n"
                                + f"Content-Length: {len(body)}\r\n\r\n".encode("ascii") + body)
            except OSError:
                pass
            finally:
                self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()


class TaskHandler(BaseHTTPRequestHandler):
    server_version = "CodeTaskService/1.0"
    sys_version = ""

    def do_GET(self):
        self.handle_api("GET")

    def do_POST(self):
        self.handle_api("POST")

    def log_message(self, fmt, *args):
        LOG.debug("%s %s", self.client_address[0], fmt, *args)

    def send_data(self, status, body, content_type, headers=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def send_json(self, status, payload, headers=None):
        self.send_data(status, json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                       "application/json; charset=utf-8", headers)

    def read_json(self):
        if self.headers.get("Transfer-Encoding") is not None:
            raise APIError(400, "Transfer-Encoding is not supported")
        sizes = self.headers.get_all("Content-Length", [])
        if not sizes:
            raise APIError(411, "Content-Length is required")
        if len(sizes) != 1 or re.fullmatch(r"[0-9]+", sizes[0]) is None:
            raise APIError(400, "Invalid Content-Length")
        size = sizes[0].lstrip("0") or "0"
        if len(size) > len(str(MAX_BODY)) or int(size) > MAX_BODY:
            raise APIError(413, "Request body exceeds 4096 bytes")
        if self.headers.get_content_type() != "application/json":
            raise APIError(415, "Content-Type must be application/json")
        try:
            data = self.rfile.read(int(size))
        except TimeoutError as exc:
            raise APIError(408, "Request body read timed out") from exc
        if len(data) != int(size):
            raise APIError(400, "Incomplete request body")
        try:
            return json.loads(data.decode("utf-8"))
        except (ValueError, RecursionError) as exc:
            raise APIError(400, "Malformed JSON") from exc

    @staticmethod
    def check_method(actual, expected):
        if actual != expected:
            raise APIError(405, "Method not allowed", {"Allow": expected})

    def handle_api(self, method):
        try:
            try:
                # Browsers cannot freely set Host; an external name resolving
                # to loopback must not gain access to this local service.
                port = self.server.server_port
                allowed = {f"{host}{suffix}" for host in ("127.0.0.1", "localhost")
                           for suffix in ("", f":{port}")}
                hosts = self.headers.get_all("Host", [])
                if len(hosts) != 1 or hosts[0].lower() not in allowed:
                    raise APIError(400, "A local Host header is required")
                self.dispatch(method)
            except APIError as exc:
                self.send_json(exc.status, {"detail": str(exc)}, exc.headers)
            except (ConnectionError, TimeoutError):
                raise
            except Exception:
                LOG.exception("Unhandled request error")
                self.send_json(500, {"detail": "Internal server error"})
        except (ConnectionError, TimeoutError):
            pass

    def dispatch(self, method):
        try:
            path = urlsplit(self.path).path
        except ValueError as exc:
            raise APIError(400, "Invalid request URL") from exc
        service = self.server.service
        store = service.store
        if path == "/healthz":
            self.check_method(method, "GET")
            return self.send_json(200, {"status": "ok"})
        if path == "/tasks":
            self.check_method(method, "POST")
            task = service.create(*parse_task(self.read_json()))
            if task is None:
                raise APIError(429, "Task queue is full", {"Retry-After": "1"})
            return self.send_json(202, task, {"Location": f"/tasks/{task['id']}"})

        match = TASK_PATH.fullmatch(path)
        if match is None:
            raise APIError(404, "Route not found")
        raw_id, route, name = match.groups()
        if name is not None and route != "artifacts":
            raise APIError(404, "Route not found")
        try:
            task_id = str(UUID(raw_id))
            if raw_id.lower() != task_id:
                raise ValueError
        except ValueError as exc:
            raise APIError(422, "Invalid task id") from exc
        if route == "cancel":
            self.check_method(method, "POST")
            task = require_task(service.cancel(task_id))
            return self.send_json(202 if task["status"] == "running" else 200, task)

        self.check_method(method, "GET")
        if route == "logs":
            log = require_task(store.get_log(task_id))
            return self.send_json(200, {
                "text": log["data"].decode("utf-8", errors="replace"),
                "size_bytes": len(log["data"]),
                "max_bytes": service.settings.max_log_bytes,
                "truncated": bool(log["truncated"]),
            })
        if route == "artifacts" and name is None:
            status, files = require_task(store.list_artifacts(task_id))
            for file in files:
                file["download_url"] = f"/tasks/{task_id}/artifacts/{file['name']}"
            return self.send_json(200, {"status": status, "artifacts": files})
        if route == "artifacts":
            data = store.get_artifact(task_id, name) if name in ARTIFACT_NAMES.values() else None
            if data is None:
                raise APIError(404, "Artifact not found")
            return self.send_data(200, data, ARTIFACT_CONTENT_TYPES[name], {
                "Content-Disposition": f'attachment; filename="{name}"',
            })
        return self.send_json(200, require_task(store.get(task_id)))


def main():
    parser = argparse.ArgumentParser(description="Start the local code task service.")
    parser.add_argument("--port", type=int, default=8000, help="Local port (0 selects a free port)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    with open_service(Settings.from_env()) as service:
        with TaskHTTPServer(("127.0.0.1", args.port), service) as server:
            print(f"http://127.0.0.1:{server.server_port}", flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
