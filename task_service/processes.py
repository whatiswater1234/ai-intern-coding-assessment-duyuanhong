import os
import signal
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path


HERE = Path(__file__).resolve().parent
WINDOWS = os.name == "nt"
if WINDOWS:
    from .windows_job import WindowsJob


@contextmanager
def state_lock(path):
    """Reject multiple service processes sharing a data directory."""
    with path.open("a+b") as lock_file:
        try:
            if WINDOWS:
                import msvcrt

                lock_file.seek(0)
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RuntimeError(f"Data directory is already in use: {path.parent}") from exc
        yield


class TaskProcess:
    def __init__(self, work, kind, runner=HERE / "runner.py"):
        self.status_file = work / "exit_code"
        self.job = WindowsJob() if WINDOWS else None
        self.process = None
        self.assigned = False
        self.stopped = False
        temp = str(work / "tmp")
        env = {key: os.environ[key] for key in ("SYSTEMROOT", "WINDIR") if key in os.environ}
        env.update(TEMP=temp, TMP=temp, TMPDIR=temp)
        try:
            self.process = subprocess.Popen(
                [sys.executable, "-I", "-B", "-u", "-X", "utf8", str(HERE / "supervisor.py"),
                 str(runner), kind, str(work / "out"), str(self.status_file)],
                cwd=work / "source",
                env=env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                bufsize=0,
                start_new_session=not WINDOWS,
                creationflags=subprocess.CREATE_NO_WINDOW if WINDOWS else 0,
            )
            if self.job is not None:
                self.job.assign(self.process.pid)
                self.assigned = True
            # The supervisor cannot start task code before containment is installed.
            self.process.stdin.write(b"1")
        except BaseException:
            self.__exit__()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        try:
            self.stop()
        finally:
            if self.process is not None:
                self.process.stdout.close()

    def stop(self):
        if self.stopped:
            return
        self.stopped = True
        if self.process is None:
            if self.job is not None:
                self.job.close()
            return
        try:
            self.process.stdin.close()
        finally:
            if self.job is not None:
                self.job.close()
                if not self.assigned and self.process.poll() is None:
                    self.process.kill()
            else:
                try:
                    os.killpg(self.process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            self.process.wait(timeout=5)
