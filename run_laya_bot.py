"""Trade the Kalshi book with one local Laya batch per changed page.

The cursor keeps moving until the listing ends. The interval pauses only
after that full pass. Exits watch the live bid and do not call the model.
Orders are sent only when ENABLE_LIVE_TRADING=I_UNDERSTAND and
AUTOBOT_ARM=I_ACCEPT_REAL_MONEY_RISK.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import time

from crypto_edge.config import SETTINGS
from crypto_edge.kalshi import Kalshi
from crypto_edge.laya_bot import LayaBookBot, LayaConfig


def write_report(path: Path, report: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(report, default=str) + "\n")
    os.replace(temporary, path)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--loop", action="store_true", help="keep paging the book; pause only after a full pass")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds to rest after the cursor finishes")
    parser.add_argument("--report", type=Path, default=Path("data/laya_status.json"))
    args = parser.parse_args()
    config = LayaConfig.from_env()
    config.status_path = str(args.report)
    bot = LayaBookBot(Kalshi(), config=config, armed=SETTINGS.live_fully_armed)
    bot.decider.load()
    bot.start_exits()
    print(json.dumps({"armed": bot.armed, "status": str(args.report),
                      "note": "model loaded; each page is decided before the next page"}), flush=True)
    try:
        while True:
            began = time.monotonic()
            try:
                report = bot.tick()
                report["updated_ts"] = time.time()
                report["error"] = report.get("last_error")
            except Exception as exc:
                report = {"mode": "laya_book", "updated_ts": time.time(), "armed": bot.armed,
                          "error": str(exc), "sweep_done": True, "last_good": bot.last_report}
            write_report(args.report, report)
            print(json.dumps({
                "updated_ts": report.get("updated_ts"),
                "markets": report.get("markets"),
                "laya_requests": report.get("laya_requests"),
                "orders": len(report.get("orders") or []),
                "open": len(report.get("open_positions") or []),
                "cash": report.get("cash"),
                "shards": report.get("shards"),
                "sweep_done": report.get("sweep_done"),
                "error": report.get("error"),
            }), flush=True)
            if not args.loop:
                break
            if report.get("sweep_done", True):
                time.sleep(max(0.0, args.interval - (time.monotonic() - began)))
    finally:
        bot.stop()


if __name__ == "__main__":
    main()
