"""Fixed task entry points. Only service-owned fixtures may reach this script."""

import json
import sys
import time
import tokenize
import unittest
import zipfile
from pathlib import Path


def lint(source, _output):
    files = sorted(source.rglob("*.py"))
    errors = 0
    for path in files:
        name = path.relative_to(source).as_posix()
        try:
            with tokenize.open(path) as file:
                text = file.read()
            compile(text, name, "exec", dont_inherit=True)
        except (SyntaxError, UnicodeError) as exc:
            print(f"{name}:{getattr(exc, 'lineno', None) or 1}: {exc}", file=sys.stderr)
            errors += 1
            continue
        for line_num, line in enumerate(text.splitlines(), start=1):
            if line.endswith((" ", "\t")):
                print(f"{name}:{line_num}: trailing whitespace", file=sys.stderr)
                errors += 1
    print(f"lint: {len(files)} Python files, {errors} issues")
    return int(errors > 0 or not files)


def test(source, output):
    sys.path.insert(0, str(source))
    suite = unittest.defaultTestLoader.discover(str(source / "tests"))
    started = time.monotonic()
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    passed = result.wasSuccessful() and result.testsRun > 0
    report = {
        "tests": result.testsRun,
        "failures": len(result.failures),
        "errors": len(result.errors),
        "skipped": len(result.skipped),
        "unexpected_successes": len(result.unexpectedSuccesses),
        "duration_seconds": round(time.monotonic() - started, 3),
        "passed": passed,
    }
    (output / "test-report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return 0 if passed else 1


def build(source, output):
    files = sorted(path for path in source.rglob("*") if path.is_file())
    with zipfile.ZipFile(output / "dist.zip", "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for path in files:
            archive.write(path, path.relative_to(source).as_posix())
    print(f"build: packaged {len(files)} files in dist.zip")
    return 0


if __name__ == "__main__":
    handlers = {"lint": lint, "test": test, "build": build}
    kind, output_dir = sys.argv[1:]
    raise SystemExit(handlers[kind](Path.cwd(), Path(output_dir)))
