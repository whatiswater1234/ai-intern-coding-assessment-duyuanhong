"""Isolated subprocess entry point; no application or third-party imports."""

import os
import signal
import subprocess
import sys
from pathlib import Path
from threading import Thread


def stop_group():
    # On Windows the service owns the kill-on-close Job Object.
    if os.name != "nt":
        os.killpg(os.getpgrp(), signal.SIGKILL)


def watch_parent():
    try:
        sys.stdin.buffer.read(1)  # EOF when the service exits, even without shutdown.
    finally:
        stop_group()


def main():
    if sys.stdin.buffer.read(1) != b"1":
        return
    if os.name != "nt":
        Thread(target=watch_parent, daemon=True).start()
    runner, kind, output_dir, exit_file = sys.argv[1:]
    try:
        completed = subprocess.run(
            [sys.executable, "-I", "-B", "-u", "-X", "utf8", runner, kind, output_dir],
            stdin=subprocess.DEVNULL,
            check=False,
        )
        Path(exit_file).write_text(str(completed.returncode), encoding="ascii")
    finally:
        # Also remove descendants left behind after a normal runner exit.
        stop_group()


if __name__ == "__main__":
    main()
