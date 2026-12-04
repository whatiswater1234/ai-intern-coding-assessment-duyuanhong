import logging
import os
import shutil
import tempfile
import time
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from threading import Condition, Event, Thread
from uuid import uuid4

from .processes import TaskProcess, state_lock
from .storage import Store


ROOT = Path(__file__).resolve().parent.parent
PRESETS = {name: ROOT / "examples" / name for name in ("sample", "failing", "slow")}
ARTIFACT_NAMES = {"test": "test-report.json", "build": "dist.zip"}
LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    workers: int = 2
    max_queued: int = 16
    max_log_bytes: int = 64 * 1024
    max_artifact_bytes: int = 4 * 1024 * 1024

    def __post_init__(self):
        if not 1 <= self.workers <= 8:
            raise ValueError("TASK_WORKERS must be between 1 and 8")
        if min(self.max_queued, self.max_log_bytes, self.max_artifact_bytes) < 1:
            raise ValueError("Resource limits must be positive")

    @classmethod
    def from_env(cls):
        return cls(Path(os.environ.get("TASK_DATA_DIR", ROOT / "tmp" / "task-service")),
                   workers=int(os.environ.get("TASK_WORKERS", "2")))


@dataclass(frozen=True)
class Outcome:
    status: str
    exit_code: int | None = None
    error: str | None = None
    artifact: tuple[str, bytes] | None = None


CANCELLED = Outcome("cancelled", error="cancelled_by_user")
SHUTDOWN = Outcome("failed", error="service_shutdown")
TIMED_OUT = Outcome("timeout", error="deadline_exceeded")


def remove_workspace(path):
    # Windows may briefly retain file handles while a killed process tree exits.
    for attempt in range(10):
        try:
            shutil.rmtree(path)
            return
        except FileNotFoundError:
            if not path.exists():
                return
            if attempt == 9:
                raise
        except OSError:
            if attempt == 9:
                raise
        time.sleep(0.05)


def ignore_sources(directory, names):
    ignored = shutil.ignore_patterns(".git", ".venv", ".pytest_cache", "__pycache__", "*.pyc")(
        directory, names
    )
    for name in set(names) - set(ignored):
        path = Path(directory) / name
        if path.is_symlink() or path.is_junction() or not (path.is_file() or path.is_dir()):
            raise ValueError("Presets may contain only regular directories and files")
    return ignored


@contextmanager
def open_service(settings):
    data_dir = settings.data_dir.resolve()
    data_dir.mkdir(parents=True, exist_ok=True)
    with state_lock(data_dir / "service.lock"), closing(Store(data_dir / "tasks.sqlite3")) as store:
        workspaces = data_dir / "workspaces"
        remove_workspace(workspaces)
        workspaces.mkdir()
        store.fail_unfinished("service_restarted")
        service = TaskService(store, workspaces, settings)
        try:
            service.start()
            yield service
        finally:
            service.shutdown()


class TaskService:
    def __init__(self, store, workspaces, settings):
        self.store = store
        self.workspaces = workspaces
        self.settings = settings
        self.ready = Condition()
        self.stopping = Event()
        self.running = {}
        self.threads = []

    def start(self):
        for index in range(self.settings.workers):
            thread = Thread(target=self._worker, name=f"task-worker-{index}")
            thread.start()
            self.threads.append(thread)

    def shutdown(self):
        with self.ready:
            self.stopping.set()
            self.ready.notify_all()
        for thread in self.threads:
            thread.join()
        self.store.fail_unfinished("service_shutdown", queued_only=True)

    def create(self, source, task_type, timeout_seconds):
        with self.ready:
            task = self.store.enqueue(str(uuid4()), source, task_type, timeout_seconds,
                                      self.settings.max_queued)
            if task is not None:
                self.ready.notify()
            return task

    def cancel(self, task_id):
        with self.ready:
            task = self.store.request_cancel(task_id)
            if task is not None and task["status"] == "running":
                self.running[task_id].set()
            return task

    def _worker(self):
        while True:
            with self.ready:
                while True:
                    if self.stopping.is_set():
                        return
                    task = self.store.claim()
                    if task is not None:
                        break
                    self.ready.wait()
                cancelled = self.running[task["id"]] = Event()
                deadline = time.monotonic() + task["timeout_seconds"]
            try:
                outcome = self._execute(task, cancelled, deadline)
            except Exception:
                LOG.exception("Task %s could not be executed or cleaned up", task["id"])
                outcome = Outcome("failed", error="internal_error")
            with self.ready:
                # Final publication and cancellation are serialized. An accepted
                # cancellation cannot be overwritten by a result already collected.
                if cancelled.is_set():
                    outcome = CANCELLED
                self.store.finish(task["id"], outcome)
                del self.running[task["id"]]

    def _halt_reason(self, cancelled, deadline):
        if cancelled.is_set():
            return CANCELLED
        if self.stopping.is_set():
            return SHUTDOWN
        if time.monotonic() >= deadline:
            return TIMED_OUT
        return None

    def _execute(self, task, cancelled, deadline):
        halted = self._halt_reason(cancelled, deadline)
        if halted is not None:
            return halted
        work = Path(tempfile.mkdtemp(prefix=task["id"] + "-", dir=self.workspaces))
        try:
            source = PRESETS[task["source"]]
            if source.is_symlink() or source.is_junction():
                raise ValueError("Preset roots may not be links")
            shutil.copytree(source, work / "source", copy_function=shutil.copyfile,
                            ignore=ignore_sources)
            for directory in ("out", "tmp"):
                (work / directory).mkdir()
            halted = self._halt_reason(cancelled, deadline)
            if halted is not None:
                return halted
            return self._run_child(work, task, cancelled, deadline)
        finally:
            remove_workspace(work)

    def _drain(self, pipe, task_id, problems):
        remaining = self.settings.max_log_bytes
        truncated = False
        try:
            while chunk := pipe.read(8192):
                if truncated or problems:
                    continue  # Keep draining after the cap or a persistence error.
                keep = chunk[:remaining]
                remaining -= len(keep)
                truncated = len(keep) < len(chunk)
                try:
                    self.store.append_log(task_id, keep, truncated)
                except Exception as exc:
                    problems.append(exc)
        except OSError as exc:
            problems.append(exc)

    def _run_child(self, work, task, cancelled, deadline):
        problems = []
        with TaskProcess(work, task["task_type"]) as child:
            reader = Thread(target=self._drain, daemon=True,
                            args=(child.process.stdout, task["id"], problems))
            reader.start()
            try:
                while True:
                    halted = self._halt_reason(cancelled, deadline)
                    if halted is not None or child.process.poll() is not None:
                        break
                    cancelled.wait(min(0.04, max(0, deadline - time.monotonic())))
            finally:
                try:
                    child.stop()
                finally:
                    reader.join(timeout=5)
            if reader.is_alive():
                raise RuntimeError("The task output pipe did not close")
        if problems:
            raise RuntimeError("Could not capture task output") from problems[0]
        if halted is not None:
            return halted
        try:
            exit_code = int(child.status_file.read_text(encoding="ascii"))
        except (FileNotFoundError, ValueError):
            return Outcome("failed", error="runner_error")
        return self._collect(work, task["task_type"], exit_code)

    def _collect(self, work, kind, exit_code):
        artifact = None
        if name := ARTIFACT_NAMES.get(kind):
            path = work / "out" / name
            if path.is_symlink() or path.is_junction():
                return Outcome("failed", exit_code, "invalid_artifact")
            if path.is_file():
                with path.open("rb") as file:
                    data = file.read(self.settings.max_artifact_bytes + 1)
                if len(data) > self.settings.max_artifact_bytes:
                    return Outcome("failed", exit_code, "artifact_too_large")
                artifact = (name, data)
            elif exit_code == 0:
                return Outcome("failed", exit_code, "artifact_missing")
        if exit_code:
            return Outcome("failed", exit_code, "process_exit_nonzero", artifact)
        return Outcome("succeeded", exit_code, artifact=artifact)
