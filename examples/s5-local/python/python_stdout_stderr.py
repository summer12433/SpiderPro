"""Deterministic, no-side-effect Python example for S5 local smoke checks."""

from __future__ import annotations

import sys


def main() -> int:
    # Keep stdout and stderr separate so the management log path can prove
    # that both durable streams are preserved.
    sys.stdout.write("python-example:stdout\n")
    sys.stderr.write("python-example:stderr\n")
    sys.stdout.flush()
    sys.stderr.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
