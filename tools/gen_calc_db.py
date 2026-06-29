#!/usr/bin/env python3
"""Generate a softIoc .db with calcExample* scalar PVs.

Example:
  python tools/gen_calc_db.py --count 1000 --scan 0.1 --output calc_1000_10hz.db
  softIocPVA -d calc_1000_10hz.db
  caget calcExample1 calcExample10000
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path


def format_scan(seconds: float) -> str:
    if seconds <= 0:
        raise ValueError("scan period must be positive")
    if seconds == int(seconds):
        n = int(seconds)
        return "1 second" if n == 1 else f"{n} second"
    text = f"{seconds:.9f}".rstrip("0").rstrip(".")
    if text.startswith("0."):
        text = "." + text[2:]
    return f"{text} second"


def write_db(path: str, lines: list[str], *, stdout: bool = False) -> None:
    body = "\n".join(lines) + "\n"
    if stdout:
        print(body, end="")
        return
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(body)


def calc_record(name: str, scan: str, counter_limit: int) -> str:
    return f"""record(calc, "{name}")
{{
    field(SCAN, "{scan}")
    field(CALC, "(A<B)?(A+C):D")
    field(INPA, "{name}.VAL  NPP NMS")
    field(INPB, "{counter_limit}")
    field(INPC, "1")
    field(INPD, "1")
}}"""


def build_db(
    *,
    count: int,
    scan: str,
    prefix: str,
    start: int,
    counter_limit: int,
) -> list[str]:
    lines = [
        f"# Generated calc PVs: {prefix}{start} .. {prefix}{start + count - 1}",
        f"# SCAN={scan!r}, counter_limit={counter_limit}",
        "# Load:  softIocPVA -d <this-file>",
        "",
    ]
    for i in range(start, start + count):
        lines.append(calc_record(f"{prefix}{i}", scan, counter_limit))
        lines.append("")
    return lines


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=100, help="number of PVs")
    parser.add_argument("--scan", type=float, default=1, help="scan period in seconds")
    parser.add_argument("-o", "--output", default="calc_test.db", help="output .db path")
    parser.add_argument("--prefix", default="calcExample", help="PV name prefix")
    parser.add_argument("--start", type=int, default=1, help="first PV index")
    parser.add_argument(
        "--counter-limit",
        type=int,
        default=100,
        help="calc counter limit (INPB); reset to 1 when reached",
    )
    parser.add_argument(
        "--stdout",
        action="store_true",
        help="write to stdout instead of --output",
    )
    args = parser.parse_args(argv)

    if args.count < 1:
        print("error: --count must be >= 1", file=sys.stderr)
        return 1
    if args.start < 0:
        print("error: --start must be >= 0", file=sys.stderr)
        return 1
    if args.counter_limit < 2:
        print("error: --counter-limit must be >= 2", file=sys.stderr)
        return 1

    try:
        scan = format_scan(args.scan)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    lines = build_db(
        count=args.count,
        scan=scan,
        prefix=args.prefix,
        start=args.start,
        counter_limit=args.counter_limit,
    )

    if args.stdout:
        write_db("", lines, stdout=True)
    else:
        out = Path(args.output)
        write_db(str(out), lines)
        print(f"wrote {out} ({args.count} calc records)", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
