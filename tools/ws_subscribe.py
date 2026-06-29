#!/usr/bin/env python3
"""Subscribe PVs via epics-rest-ws WebSocket.

  pip install websockets
  python ws_subscribe.py
  python ws_subscribe.py --count 1000 --url ws://127.0.0.1:8000/api/ws
  python ws_subscribe.py --prefix wfExample --count 100 --verbose
      # verbose: decodes b64arr into b64value (full array) for printing
"""

import argparse
import asyncio
import base64
import json
import struct
import sys
import time

import websockets

DEFAULT_URL = "ws://127.0.0.1:8000/api/ws"
STATS_INTERVAL = 5.0

_B64DTYPE_FORMAT: dict[str, str] = {
    "float64": "d",
    "int8": "b",
    "int16": "h",
    "int32": "i",
    "int64": "q",
}


def decode_b64arr(b64arr: str, b64dtype: str) -> list:
    fmt = _B64DTYPE_FORMAT.get(b64dtype)
    if fmt is None:
        raise ValueError(f"unsupported b64dtype: {b64dtype!r}")

    raw = base64.b64decode(b64arr)
    item_size = struct.calcsize(f"<{fmt}")
    if item_size == 0 or len(raw) % item_size != 0:
        raise ValueError(
            f"b64arr length {len(raw)} is not a multiple of {item_size} for {b64dtype}"
        )

    count = len(raw) // item_size
    values = struct.unpack(f"<{count}{fmt}", raw)
    if b64dtype == "int64":
        return [int(v) for v in values]
    if b64dtype == "float64":
        return [float(v) for v in values]
    return list(values)


def format_verbose_update(msg: dict) -> dict:
    out = dict(msg)
    b64arr = msg.get("b64arr")
    if b64arr is None:
        return out
    b64dtype = msg.get("b64dtype")
    if b64dtype is None:
        return out
    try:
        out["b64value"] = decode_b64arr(b64arr, b64dtype)
    except (ValueError, struct.error) as exc:
        print(f"decode failed for {msg.get('pv')}: {exc}", file=sys.stderr)
    return out


async def run(args: argparse.Namespace) -> None:
    names = [f"{args.prefix}{i}" for i in range(1, args.count + 1)]
    batch_count = (len(names) + args.batch_size - 1) // args.batch_size if names else 0

    print(f"connect {args.url}")
    print(f"subscribe {len(names)} PVs ({names[0]} … {names[-1]})")

    updates = 0
    errors = 0
    last_stats = time.monotonic()

    async with websockets.connect(args.url) as ws:
        for start in range(0, len(names), args.batch_size):
            chunk = names[start : start + args.batch_size]
            await ws.send(json.dumps({"type": "subscribe", "pvs": chunk}))

        print(f"subscribed {len(names)} PVs in {batch_count} batch(es), waiting (Ctrl+C to stop)")

        while True:
            msg = json.loads(await ws.recv())
            msg_type = msg.get("type")

            if msg_type == "error":
                errors += 1
                print(f"ERROR: {msg.get('message', msg)}")
                continue
            if msg_type != "update":
                continue

            updates += 1
            if args.verbose:
                print(json.dumps(format_verbose_update(msg), ensure_ascii=False))
                print()
                continue

            now = time.monotonic()
            if now - last_stats >= STATS_INTERVAL:
                elapsed = now - last_stats
                rate = updates / elapsed if elapsed else 0
                print(
                    f"updates={updates} errors={errors} "
                    f"~{rate:.0f} msg/s (last pv={msg.get('pv')})"
                )
                updates = 0
                last_stats = now


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=DEFAULT_URL, help="WebSocket URL")
    parser.add_argument("--prefix", default="calcExample", help="PV name prefix")
    parser.add_argument("--count", type=int, default=100, help="number of PVs")
    parser.add_argument("--batch-size", type=int, default=500, help="PVs per subscribe message")
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="print every update JSON (default: stats every 5s)",
    )
    args = parser.parse_args()

    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        print("\nstopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
