#!/usr/bin/env python3
"""Generate a softIoc .db with wfExample* waveform PVs (calc -> compress -> wf).

Example:
  python tools/gen_wf_db.py --count 100 --scan 0.1 --points 1000 -o wf_test.db
  softIocPVA -d wf_test.db
  caget wfExample1 wfExample100
  camonitor wfExample1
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


def wf_chain(
    *,
    calc_name: str,
    comp_name: str,
    wf_name: str,
    scan: str,
    points: int,
    counter_limit: int,
) -> list[str]:
    return [
        f"""record(calc, "{calc_name}")
{{
    field(SCAN, "{scan}")
    field(FLNK, "{comp_name}")
    field(CALC, "(A<B)?(A+C):D")
    field(INPA, "{calc_name}.VAL  NPP NMS")
    field(INPB, "{counter_limit}")
    field(INPC, "1")
    field(INPD, "1")
}}""",
        f"""record(compress, "{comp_name}")
{{
    field(INP, "{calc_name}.VAL  NPP NMS")
    field(ALG, "Circular Buffer")
    field(NSAM, "{points}")
    field(PBUF, "YES")
    field(FLNK, "{wf_name}")
}}""",
        f"""record(waveform, "{wf_name}")
{{
    field(FTVL, "FLOAT")
    field(NELM, "{points}")
    field(INP, "{comp_name}  NPP NMS")
}}""",
    ]


def build_db(
    *,
    count: int,
    scan: str,
    points: int,
    prefix_calc: str,
    prefix_comp: str,
    prefix_wf: str,
    start: int,
    counter_limit: int,
) -> list[str]:
    end = start + count - 1
    lines = [
        f"# Generated waveform PVs: {prefix_wf}{start} .. {prefix_wf}{end}",
        f"# Each chain: {prefix_calc}* -> {prefix_comp}* -> {prefix_wf}*",
        f"# SCAN={scan!r}, points={points}, counter_limit={counter_limit}",
        "# Load:  softIocPVA -d <this-file>",
        "",
    ]
    for i in range(start, start + count):
        blocks = wf_chain(
            calc_name=f"{prefix_calc}{i}",
            comp_name=f"{prefix_comp}{i}",
            wf_name=f"{prefix_wf}{i}",
            scan=scan,
            points=points,
            counter_limit=counter_limit,
        )
        for block in blocks:
            lines.append(block)
            lines.append("")
    return lines


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=100, help="number of waveform PVs")
    parser.add_argument("--scan", type=float, default=1, help="calc scan period in seconds")
    parser.add_argument(
        "--points",
        type=int,
        default=100,
        help="elements per waveform (NSAM and NELM)",
    )
    parser.add_argument("-o", "--output", default="wf_test.db", help="output .db path")
    parser.add_argument("--prefix-calc", default="calcExample", help="calc PV prefix")
    parser.add_argument("--prefix-comp", default="wfComp", help="compress PV prefix")
    parser.add_argument("--prefix-wf", default="wfExample", help="waveform PV prefix")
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
    if args.points < 1:
        print("error: --points must be >= 1", file=sys.stderr)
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
        points=args.points,
        prefix_calc=args.prefix_calc,
        prefix_comp=args.prefix_comp,
        prefix_wf=args.prefix_wf,
        start=args.start,
        counter_limit=args.counter_limit,
    )

    if args.stdout:
        write_db("", lines, stdout=True)
    else:
        out = Path(args.output)
        write_db(str(out), lines)
        records = args.count * 3
        print(
            f"wrote {out} ({args.count} wf PVs, {records} records total)",
            file=sys.stderr,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
