from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import mimetypes
import os
from pathlib import Path
import threading
from urllib.parse import urlparse, parse_qs
import time

from crypto_edge.autobot import CryptoAutoTrader
from crypto_edge.config import SETTINGS
from crypto_edge.engine import CryptoEngine
from crypto_edge.assets import CF_INDEX_BY_ASSET, SUPPORTED_ASSETS

BASE = Path(__file__).resolve().parent
WEB = BASE / "web"
engine = CryptoEngine()
bot = CryptoAutoTrader(engine)
# Keep the dashboard's public-reference board warm while trading is stopped.
# Starting authenticated market-data streams cannot place orders; entry control
# remains solely with the explicit live-start confirmation below.
engine.start_live_feeds()


def _warm_dashboard_feeds() -> None:
    """Populate read-only market subscriptions without enabling execution."""
    while True:
        try:
            if not bot.running and not (bot.scan_thread and bot.scan_thread.is_alive()):
                bot._discover_markets()
        except Exception as exc:
            print(f"[web] dashboard feed warm-up warning: {exc}")
        time.sleep(max(10, SETTINGS.market_discovery_seconds))


threading.Thread(target=_warm_dashboard_feeds, daemon=True, name="jev-dashboard-feed-warmup").start()


class Handler(BaseHTTPRequestHandler):
    server_version = "JevCryptoLive/1.0"

    def log_message(self, fmt: str, *args) -> None:
        print(f"[web] {self.address_string()} - {fmt % args}")

    def _json(self, payload: dict, status: int = 200):
        raw = json.dumps(payload, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.end_headers()
        self._write(raw)

    def _write(self, raw: bytes) -> None:
        try:
            self.wfile.write(raw)
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
            return

    def _file(self, path: Path):
        if not path.is_file():
            return self._json({"ok": False, "error": "not found"}, 404)
        raw = path.read_bytes()
        mime = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        self.send_response(200)
        self.send_header("Content-Type", mime + ("; charset=utf-8" if mime.startswith("text/") or mime == "application/javascript" else ""))
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self'; connect-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'",
        )
        self.end_headers()
        self._write(raw)

    def _body(self) -> dict:
        n = int(self.headers.get("Content-Length", "0") or 0)
        if n <= 0 or n > 2_000_000:
            raise ValueError("invalid request body")
        data = json.loads(self.rfile.read(n).decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("JSON body must be an object")
        return data

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/":
            return self._file(WEB / "index.html")
        if path == "/styles.css":
            return self._file(WEB / "styles.css")
        if path == "/app.js":
            return self._file(WEB / "app.js")
        if path == "/api/status":
            return self._json({
                "ok": True,
                "name": "JEV//CRYPTO AUTOPILOT",
                "mode": "LIVE",
                "environment": "PROD",
                "jev_model": SETTINGS.jev_model,
                "openrouter_configured": bool(SETTINGS.openrouter_api_key),
                "kalshi_credentials_ready": bool(SETTINGS.kalshi_api_key_id and SETTINGS.kalshi_private_key_path),
                "real_money_armed": SETTINGS.live_fully_armed,
                "series": SETTINGS.series_list,
                "supported_assets": list(SUPPORTED_ASSETS),
                "cf_indexes": dict(CF_INDEX_BY_ASSET),
            })
        if path == "/api/bot/status":
            return self._json({"ok": True, "bot": bot.status()})
        if path == "/api/live":
            query = parse_qs(urlparse(self.path).query)
            asset = query.get("asset", ["BTC"])[0].upper()
            if asset not in SUPPORTED_ASSETS:
                return self._json({"ok": False, "error": "unsupported asset"}, 400)
            try:
                window = max(60, min(1800, int(query.get("seconds", ["300"])[0])))
            except ValueError:
                return self._json({"ok": False, "error": "invalid time window"}, 400)
            ts, px = engine.cf_stream.series(asset, window)
            ticker = query.get("ticker", [""])[0]
            # Memory-only reads: dashboard updates never trigger modeling or REST.
            return self._json({"ok": True, "server_ts": time.time(), "asset": asset,
                               "history": [{"t": float(t), "p": float(p)} for t, p in zip(ts, px)],
                               "feed": engine.cf_stream.meta(asset),
                               "book": engine.market_stream.snapshot(ticker) if ticker else None})
        if path == "/api/markets":
            return self._json({"ok": True, "board": engine.discover()})
        if path == "/api/laya":
            report = BASE / "data" / "laya_status.json"
            try:
                payload = json.loads(report.read_text())
            except (OSError, ValueError):
                payload = {"mode": "laya_book", "error": "Laya book bot has not reported yet"}
            return self._json({"ok": True, "laya": payload})
        if path == "/api/universal":
            report = BASE / "data" / "universal_status.json"
            try:
                payload = json.loads(report.read_text())
            except (OSError, ValueError):
                payload = {"mode":"shadow", "error":"Market-wide scout has not reported yet"}
            return self._json({"ok": True, "scout": payload})
        return self._json({"ok": False, "error": "not found"}, 404)

    def do_POST(self):
        path = urlparse(self.path).path
        try:
            data = self._body()
            if path == "/api/analyze":
                ticker = str(data.get("ticker") or "").strip()
                if not ticker:
                    raise ValueError("ticker required")
                if bot.runtime()["profit_mode"] == "price_only":
                    analysis = bot.latest_analyses.get(ticker)
                    if analysis is None:
                        raise ValueError("No live Price Only snapshot for this market yet; run a scan")
                else:
                    analysis = (bot._analysis_with_cache(ticker) if bool(data.get("use_jev", True))
                                else engine.analyze(ticker, allow_jev=False))
                return self._json({"ok": True, "analysis": analysis})

            if path == "/api/bot/start":
                return self._json({"ok": True, "bot": bot.start(str(data.get("confirmation") or ""))})
            if path == "/api/bot/pause":
                return self._json({"ok": True, "bot": bot.pause_entries()})
            if path == "/api/bot/shutdown":
                return self._json({"ok": True, "bot": bot.shutdown_engine()})
            if path == "/api/bot/kill":
                return self._json({"ok": True, "bot": bot.kill(str(data.get("reason") or "manual kill switch"))})
            if path == "/api/bot/reset":
                return self._json({"ok": True, "bot": bot.reset_kill(str(data.get("confirmation") or ""))})
            if path == "/api/bot/scan":
                return self._json({"ok": True, "bot": bot.scan_now()})
            if path == "/api/bot/settings":
                values = data.get("settings") or {}
                if not isinstance(values, dict):
                    raise ValueError("settings must be an object")
                updated = bot.update_runtime(values, str(data.get("confirmation") or ""))
                return self._json({"ok": True, "settings": updated, "bot": bot.status()})
            if path == "/api/bot/close":
                pid = int(data.get("position_id"))
                return self._json({"ok": True, "bot": bot.close_position(pid, str(data.get("confirmation") or ""))})
            return self._json({"ok": False, "error": "not found"}, 404)
        except Exception as exc:
            return self._json({"ok": False, "error": str(exc)}, 400)


def main() -> int:
    host = os.getenv("JEV_CRYPTO_HOST", "127.0.0.1")
    port = int(os.getenv("JEV_CRYPTO_PORT", "8090"))
    print(f"JEV//CRYPTO AUTOPILOT -> http://{host}:{port}")
    print("Production Kalshi only. Ctrl+C stops the backend process.")
    server = ThreadingHTTPServer((host, port), Handler)
    bot.resume_management()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
