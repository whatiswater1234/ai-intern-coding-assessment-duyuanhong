import tempfile
import threading
import time
import unittest
from pathlib import Path

from task_service.processes import TaskProcess


RUNNER_WITH_DESCENDANT = """\
import subprocess, sys, time
from pathlib import Path

subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"],
                 stdin=subprocess.DEVNULL, stdout=sys.stdout, stderr=sys.stderr)
print("descendant is holding the stdout pipe", flush=True)
Path(sys.argv[2], "ready").touch()
if sys.argv[1] == "wait":
    time.sleep(10)
"""


class ProcessTreeTest(unittest.TestCase):
    def test_close_cleans_descendant_after_normal_exit_or_interrupt(self):
        for kind in ("exit", "wait"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as temp:
                work = Path(temp)
                for directory in ("source", "out", "tmp"):
                    (work / directory).mkdir()
                runner = work / "spawn.py"
                runner.write_text(RUNNER_WITH_DESCENDANT, encoding="utf-8")
                with TaskProcess(work, kind, runner=runner) as child:
                    output = []
                    reader = threading.Thread(target=lambda: output.append(child.process.stdout.read()),
                                              daemon=True)
                    reader.start()
                    try:
                        deadline = time.monotonic() + 5
                        while not (work / "out" / "ready").exists():
                            self.assertLess(time.monotonic(), deadline)
                            time.sleep(0.02)
                        if kind == "exit":
                            child.process.wait(timeout=5)
                            self.assertEqual(child.status_file.read_text(), "0")
                    finally:
                        child.stop()
                        reader.join(timeout=2)
                    self.assertFalse(reader.is_alive(), "descendant kept stdout open")
                    self.assertIn(b"descendant is holding the stdout pipe", output[0])
