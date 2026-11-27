"""Read-only exchange-wide scout. It never submits an order."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import time

from crypto_edge.universal_shadow import UniversalShadow


def write_report(path: Path, report: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    os.replace(temporary, path)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--loop", action="store_true", help="keep scanning and labeling")
    parser.add_argument("--interval", type=float, default=5.0, help="seconds between scans")
    parser.add_argument("--enable-jev", action="store_true", help="allow up to six Jev shadow calls/hour")
    parser.add_argument("--allow-price-only-shadow-jev", action="store_true",
                        help="explicitly allow scout Jev calls while the separate crypto bot is in NO JEV mode")
    parser.add_argument("--log-every", type=float, default=60.0, help="minimum seconds between healthy progress lines")
    parser.add_argument("--report", type=Path, default=Path("data/universal_status.json"))
    args = parser.parse_args()
    scout = UniversalShadow(allow_price_only_shadow_jev=args.allow_price_only_shadow_jev)
    last_log = 0.0
    try:
        while True:
            began = time.monotonic()
            try:
                report = scout.tick(call_jev=args.enable_jev)
                report["updated_ts"] = time.time()
                report["tick_seconds"] = round(time.monotonic()-began,3)
                report["jev_enabled"] = args.enable_jev
                report["error"] = None
            except Exception as exc:
                report = {"mode":"shadow", "updated_ts":time.time(),
                          "jev_enabled":args.enable_jev, "error":str(exc),
                          "last_good":scout.status()}
            write_report(args.report, report)
            universe = report.get("universe") or (report.get("last_good") or {}).get("universe") or {}
            if report["error"] or time.monotonic()-last_log >= args.log_every or not args.loop:
                print(json.dumps({"updated_ts":report["updated_ts"],
                                  "markets_seen":universe.get("markets_seen"),
                                  "candidates":universe.get("candidates"),
                                  "error":report["error"]}), flush=True)
                last_log = time.monotonic()
            if not args.loop:
                break
            time.sleep(max(0.0, args.interval-(time.monotonic()-began)))
    finally:
        scout.stream.stop()


if __name__ == "__main__":
    main()
