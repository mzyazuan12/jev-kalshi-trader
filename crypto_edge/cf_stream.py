from __future__ import annotations

import asyncio
from collections import deque
import json
import threading
import time
from typing import Any

import numpy as np

from .assets import ASSET_BY_CF_INDEX, CF_INDEX_BY_ASSET, SUPPORTED_ASSETS


class CFBenchmarkStream:
    """Authenticated Kalshi WebSocket consumer for exact supported-crypto CF RTIs.

    It listens to both the once-per-second channel (which includes the 60-second
    and final-minute averages) and the 5Hz channel (high-frequency raw index ticks).
    Failure is non-fatal: callers can fall back to the REST passthrough or exchange
    proxies.
    """

    WS_URL = "wss://external-api-ws.kalshi.com/trade-api/ws/v2"
    INDEX_TO_ASSET = ASSET_BY_CF_INDEX

    def __init__(self, kalshi):
        self.k = kalshi
        self._lock = threading.RLock()
        self._ticks = {asset: deque(maxlen=12000) for asset in SUPPORTED_ASSETS}
        # The once-per-second channel and the 5 Hz channel are both useful for
        # modelling.  Both are exact live CF RTIs; retain the faster subset
        # separately so a healthy 1 Hz feed cannot be mislabeled as 5 Hz.
        self._ticks_5hz = {asset: deque(maxlen=12000) for asset in SUPPORTED_ASSETS}
        self._avg60: dict[str, float | None] = {asset: None for asset in SUPPORTED_ASSETS}
        self._quarter_avg: dict[str, float | None] = {asset: None for asset in SUPPORTED_ASSETS}
        self._last_rx: dict[str, float | None] = {asset: None for asset in SUPPORTED_ASSETS}
        self._last_5hz_rx: dict[str, float | None] = {asset: None for asset in SUPPORTED_ASSETS}
        self._last_source_ts: dict[str, float | None] = {asset: None for asset in SUPPORTED_ASSETS}
        self._last_5hz_source_ts: dict[str, float | None] = {asset: None for asset in SUPPORTED_ASSETS}
        self._seq_by_sid: dict[int, int] = {}
        self._sequence_errors = 0
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._started = False
        self._connected = False
        self._reconnects = 0
        self._last_error: str | None = None
        self._update_callback = None

    def start(self) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._stop.clear()
            self._started = True
            self._thread = threading.Thread(target=self._runner, daemon=True, name="kalshi-cf-rti-stream")
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def set_update_callback(self, callback) -> None:
        self._update_callback = callback

    def _reset_live_freshness_locked(self) -> None:
        """Invalidate a connection generation without discarding useful history."""
        self._seq_by_sid.clear()
        self._last_rx = {asset: None for asset in SUPPORTED_ASSETS}
        self._last_5hz_rx = {asset: None for asset in SUPPORTED_ASSETS}
        self._last_source_ts = {asset: None for asset in SUPPORTED_ASSETS}
        self._last_5hz_source_ts = {asset: None for asset in SUPPORTED_ASSETS}

    def _runner(self) -> None:
        asyncio.run(self._loop())

    async def _connect(self):
        import websockets
        headers = self.k._headers("GET", "/trade-api/ws/v2")
        kwargs = {"ping_interval": 20, "ping_timeout": 20, "close_timeout": 5}
        try:
            return await websockets.connect(self.WS_URL, additional_headers=headers, **kwargs)
        except TypeError:
            # Compatibility with older websockets releases.
            return await websockets.connect(self.WS_URL, extra_headers=headers, **kwargs)

    async def _loop(self) -> None:
        delay = 0.5
        while not self._stop.is_set():
            try:
                async with await self._connect() as ws:
                    with self._lock:
                        # A new socket must not authorize using a pre-disconnect
                        # receipt timestamp.  Old ticks remain useful model history,
                        # but only a tick received on this connection is live.
                        self._reset_live_freshness_locked()
                        self._connected = True
                    delay = 0.5
                    await ws.send(json.dumps({
                        "id": 1,
                        "cmd": "subscribe",
                        "params": {
                            "channels": ["cfbenchmarks_value"],
                            "index_ids": list(CF_INDEX_BY_ASSET.values()),
                        },
                    }))
                    await ws.send(json.dumps({
                        "id": 2,
                        "cmd": "subscribe",
                        "params": {
                            "channels": ["cfbenchmarks_value_5hz"],
                            "index_ids": list(CF_INDEX_BY_ASSET.values()),
                        },
                    }))
                    async for raw in ws:
                        if self._stop.is_set():
                            break
                        try:
                            data = json.loads(raw)
                        except Exception as exc:
                            with self._lock:
                                self._last_error = f"decode: {exc}"
                            continue
                        if data.get("type") == "error":
                            message = (data.get("msg") or {}).get("msg") or data.get("msg")
                            raise RuntimeError(f"Kalshi CF stream error: {message}")
                        # Let sequence faults escape to the reconnect path; merely
                        # logging them would continue to authorize a gapped stream.
                        self._handle(data)
            except Exception as exc:
                with self._lock:
                    self._connected = False
                    self._reset_live_freshness_locked()
                    self._last_error = str(exc)
                    self._reconnects += 1
                await asyncio.sleep(delay)
                delay = min(12.0, delay * 1.8)
        with self._lock:
            self._connected = False
            self._reset_live_freshness_locked()

    def _check_seq(self, data: dict[str, Any]) -> None:
        sid = data.get("sid")
        seq = data.get("seq")
        if sid is None or seq is None:
            return
        try:
            sid_i, seq_i = int(sid), int(seq)
        except (TypeError, ValueError) as exc:
            raise RuntimeError(f"Kalshi CF stream invalid sequence sid={sid!r} seq={seq!r}") from exc
        with self._lock:
            previous = self._seq_by_sid.get(sid_i)
            if previous is not None and seq_i != previous + 1:
                self._sequence_errors += 1
                self._connected = False
                self._reset_live_freshness_locked()
                raise RuntimeError(
                    f"Kalshi CF stream sequence gap sid={sid_i}: expected {previous + 1}, got {seq_i}"
                )
            self._seq_by_sid[sid_i] = seq_i

    def _append(self, asset: str, ts_ms: Any, value: Any, *, is_5hz: bool = False) -> None:
        try:
            ts = float(ts_ms) / 1000.0
            px = float(value)
        except Exception:
            return
        if px <= 0 or ts <= 0:
            return
        receipt_ts = time.time()
        with self._lock:
            def append_to(q: deque[tuple[float, float]]) -> bool:
                if q and ts < q[-1][0] - 0.001:
                    return False
                if q and abs(ts - q[-1][0]) < 1e-6:
                    q[-1] = (ts, px)
                else:
                    q.append((ts, px))
                return True

            if is_5hz:
                if not append_to(self._ticks_5hz[asset]):
                    return
                self._last_5hz_rx[asset] = receipt_ts
                self._last_5hz_source_ts[asset] = ts
            elif not append_to(self._ticks[asset]):
                return
            self._last_rx[asset] = receipt_ts
            self._last_source_ts[asset] = ts
        if self._update_callback is not None:
            try:
                self._update_callback(asset, px)
            except Exception:
                # A scheduler failure cannot invalidate the exact reference feed.
                pass

    def _handle(self, data: dict[str, Any]) -> None:
        typ = str(data.get("type") or "")
        if not typ.startswith("cfbenchmarks_"):
            return
        self._check_seq(data)
        if typ not in {"cfbenchmarks_value", "cfbenchmarks_value_5hz"}:
            return
        msg = data.get("msg") or {}
        index_id = str(msg.get("index_id") or "")
        asset = self.INDEX_TO_ASSET.get(index_id)
        if not asset:
            return
        if typ == "cfbenchmarks_value_5hz":
            self._append(
                asset,
                msg.get("source_ts_ms") or msg.get("received_at"),
                msg.get("value_usd"),
                is_5hz=True,
            )
            return
        if typ == "cfbenchmarks_value":
            raw = msg.get("data")
            source_ts = msg.get("received_at")
            value = None
            if isinstance(raw, str):
                try:
                    decoded = json.loads(raw)
                    source_ts = decoded.get("time") or source_ts
                    value = decoded.get("value")
                except Exception:
                    pass
            self._append(asset, source_ts, value)
            try:
                avg = msg.get("avg_60s_data") or {}
                qavg = msg.get("last_60s_windowed_average_15min") or {}
                with self._lock:
                    if avg.get("value") is not None:
                        self._avg60[asset] = float(avg["value"])
                    if qavg.get("value") is not None:
                        self._quarter_avg[asset] = float(qavg["value"])
            except Exception:
                pass

    def series(
        self,
        asset: str,
        seconds: int = 1800,
        *,
        require_5hz: bool = False,
    ) -> tuple[np.ndarray, np.ndarray]:
        asset = asset.upper()
        cutoff = time.time() - max(60, int(seconds))
        with self._lock:
            source = self._ticks_5hz if require_5hz else self._ticks
            rows = [(t, p) for t, p in source.get(asset, ()) if t >= cutoff]
        if not rows:
            return np.array([], dtype=float), np.array([], dtype=float)
        return (
            np.asarray([x[0] for x in rows], dtype=float),
            np.asarray([x[1] for x in rows], dtype=float),
        )

    def wait_ready(
        self,
        assets: list[str] | set[str],
        min_points: int = 25,
        timeout: float = 6.0,
        *,
        require_5hz: bool = False,
    ) -> bool:
        wanted = {str(asset).upper() for asset in assets if str(asset).upper() in self._ticks}
        deadline = time.monotonic() + max(0.0, float(timeout))
        while time.monotonic() < deadline:
            cutoff = time.time() - 30.0
            with self._lock:
                source = self._ticks_5hz if require_5hz else self._ticks
                ready = all(sum(1 for ts, _ in source[asset] if ts >= cutoff) >= min_points for asset in wanted)
            if wanted and ready:
                return True
            time.sleep(0.02)
        return False

    def meta(self, asset: str) -> dict[str, Any]:
        asset = asset.upper()
        with self._lock:
            last = self._last_rx.get(asset)
            last_5hz = self._last_5hz_rx.get(asset)
            source_ts = self._last_source_ts.get(asset)
            source_5hz_ts = self._last_5hz_source_ts.get(asset)
            latest = self._ticks.get(asset)[-1][1] if self._ticks.get(asset) else None
            latest_5hz = self._ticks_5hz.get(asset)[-1][1] if self._ticks_5hz.get(asset) else None
            cutoff = time.time() - 30.0
            now = time.time()
            points = sum(1 for ts, _ in self._ticks.get(asset, ()) if ts >= cutoff)
            points_5hz = sum(1 for ts, _ in self._ticks_5hz.get(asset, ()) if ts >= cutoff)
            age = (now - last) if last else None
            age_5hz = (now - last_5hz) if last_5hz else None
            source_age = (now - source_ts) if source_ts else None
            source_age_5hz = (now - source_5hz_ts) if source_5hz_ts else None
            source_fresh = source_age is not None and -1.0 <= source_age < 5.0
            source_5hz_fresh = source_age_5hz is not None and -1.0 <= source_age_5hz < 5.0
            normal_live_ready = bool(
                self._connected and age is not None and age < 5.0 and source_fresh and points >= 25
            )
            fast_live_ready = bool(
                self._connected and age_5hz is not None and age_5hz < 5.0
                and source_5hz_fresh and points_5hz >= 25
            )
            return {
                "cf_stream_connected": self._connected,
                "cf_latest": latest,
                "cf_avg_60s": self._avg60.get(asset),
                "cf_final_minute_avg": self._quarter_avg.get(asset),
                "cf_stream_age_seconds": age,
                "cf_source_age_seconds": source_age,
                "cf_points_30s": points,
                "cf_live_ready": normal_live_ready or fast_live_ready,
                "cf_5hz_latest": latest_5hz,
                "cf_5hz_stream_age_seconds": age_5hz,
                "cf_5hz_source_age_seconds": source_age_5hz,
                "cf_5hz_points_30s": points_5hz,
                "cf_5hz_ready": fast_live_ready,
                "cf_stream_reconnects": self._reconnects,
                "cf_stream_sequence_errors": self._sequence_errors,
                "cf_stream_error": self._last_error,
            }

    def stats(self) -> dict[str, Any]:
        result = {
            "started": self._started,
            "connected": self._connected,
            "reconnects": self._reconnects,
            "last_error": self._last_error,
        }
        result.update({asset.lower(): self.meta(asset) for asset in SUPPORTED_ASSETS})
        result["assets_ready"] = sum(
            1 for asset in SUPPORTED_ASSETS
            if result[asset.lower()]["cf_latest"] is not None
            and result[asset.lower()]["cf_stream_age_seconds"] is not None
            and float(result[asset.lower()]["cf_stream_age_seconds"]) < 5.0
        )
        result["assets_live_ready"] = sum(
            1 for asset in SUPPORTED_ASSETS if result[asset.lower()]["cf_live_ready"]
        )
        result["assets_5hz_ready"] = sum(
            1 for asset in SUPPORTED_ASSETS if result[asset.lower()]["cf_5hz_ready"]
        )
        result["assets_total"] = len(SUPPORTED_ASSETS)
        return result
