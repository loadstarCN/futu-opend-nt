"""Manually check an installed adapter against an OpenD gateway, read-only.

Run `python tests/integration/test_connect.py --instrument 00700.HKEX --json`.
Use `--quotes-only` to skip all account queries. No trading password is used.
"""

from __future__ import annotations

import sys

from futu_opend_nt.cli import main as run_cli


def main(argv: list[str] | None = None) -> int:
    return run_cli(["doctor", *(sys.argv[1:] if argv is None else argv)])


if __name__ == "__main__":
    raise SystemExit(main())
