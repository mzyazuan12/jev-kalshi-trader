from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import threading
import time
from typing import Any

import numpy as np
import requests

from .features import extract_price_series, resample_last_per_second


@dataclass
class PriceBundle:
    timestamps: np.ndarray
    prices: np.ndarray
    source: str
    is_proxy: bool
    note: str
    exchange: dict[str, Any]
    # This is deliberately stricter than `is_proxy=False`: authenticated REST
    # history and an event chart are exact reference families, but neither is a
    # current 5 Hz stream.
    is_exact_cf_5hz: bool = False
    # Kalshi settles crypto contracts from the live CF RTI.  Some supported
    # indices publish at 5 Hz and the remainder publish once per second; both
    # are authoritative live references, unlike REST history or a spot proxy.
    is_exact_cf_live: bool = False


class ExternalCryptoFeeds:
    """Small public-feed cache. No paid market-data API is required."""

    def __init__(self, timeout: float = 6.0):
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": "JEV-Crypto-Live/1.0"})
        self._session_owner = threading.get_ident()
        self._worker_sessions = threading.local()
        self.lock = threading.Lock()
        self.cache: dict[str, tuple[float, Any]] = {}
        self._key_locks_guard = threading.Lock()
        self._key_locks: dict[str, threading.Lock] = {}

    def _session(self):
        if threading.get_ident() == self._session_owner:
            return self.session
        session = getattr(self._worker_sessions, "session", None)
        if session is None:
            session = requests.Session()
            session.headers.update({"User-Agent": "JEV-Crypto-Live/1.0"})
            self._worker_sessions.session = session
        return session

    def _cached(self, key: str, ttl: float, loader):
        with self._key_locks_guard:
            key_lock = self._key_locks.setdefault(key, threading.Lock())
        with key_lock:
            with self.lock:
                row = self.cache.get(key)
                if row and time.time() - row[0] <= ttl:
                    return row[1]
            value = loader()
            with self.lock:
                self.cache[key] = (time.time(), value)
            return value

    @staticmethod
    def _book_metrics(bids, asks) -> dict[str, float | None]:
        try:
            bid = float(bids[0][0])
            ask = float(asks[0][0])
            mid = (bid + ask) / 2.0
            spread_bps = (ask / bid - 1.0) * 10000.0 if bid > 0 else None
            bid_qty = sum(float(x[1]) for x in bids[:20])
            ask_qty = sum(float(x[1]) for x in asks[:20])
            denom = bid_qty + ask_qty
            imbalance = (bid_qty - ask_qty) / denom if denom > 0 else 0.0
            return {"bid": bid, "ask": ask, "mid": mid, "spread_bps": spread_bps, "imbalance": imbalance}
        except Exception:
            return {"bid": None, "ask": None, "mid": None, "spread_bps": None, "imbalance": None}

    def coinbase(self, asset: str) -> dict[str, Any]:
        asset = asset.upper()
        product = f"{asset}-USD"

        def load_book():
            r = self._session().get(
                f"https://api.exchange.coinbase.com/products/{product}/book",
                params={"level": 2}, timeout=self.timeout
            )
            r.raise_for_status()
            data = r.json()
            return self._book_metrics(data.get("bids", []), data.get("asks", []))

        def load_history():
            ts: list[float] = []
            px: list[float] = []
            r = self._session().get(
                f"https://api.exchange.coinbase.com/products/{product}/candles",
                params={"granularity": 60}, timeout=self.timeout
            )
            r.raise_for_status()
            for row in r.json():
                if isinstance(row, list) and len(row) >= 5:
                    ts.append(float(row[0])); px.append(float(row[4]))
            trades = self._session().get(
                f"https://api.exchange.coinbase.com/products/{product}/trades",
                params={"limit": 300}, timeout=self.timeout
            )
            trades.raise_for_status()
            for trade in trades.json():
                try:
                    t = datetime.fromisoformat(str(trade["time"]).replace("Z", "+00:00")).timestamp()
                    p = float(trade["price"])
                except Exception:
                    continue
                ts.append(t); px.append(p)
            pairs = sorted({round(t, 3): p for t, p in zip(ts, px) if p > 0}.items())
            return (
                np.asarray([x[0] for x in pairs], dtype=float),
                np.asarray([x[1] for x in pairs], dtype=float),
            )

        book = self._cached(f"cb-book:{asset}", 2.0, load_book)
        history = self._cached(f"cb-hist:{asset}", 20.0, load_history)
        return {"book": book, "history": history}

    def kraken(self, asset: str) -> dict[str, Any]:
        asset = asset.upper()
        pair = "XBTUSD" if asset == "BTC" else f"{asset}USD"

        def load_book():
            r = self._session().get(
                "https://api.kraken.com/0/public/Depth",
                params={"pair": pair, "count": 25}, timeout=self.timeout
            )
            r.raise_for_status()
            data = r.json()
            if data.get("error"):
                raise RuntimeError(str(data["error"]))
            result = data.get("result", {})
            key = next(iter(result), None)
            if not key:
                raise RuntimeError("Kraken returned no depth")
            return self._book_metrics(result[key].get("bids", []), result[key].get("asks", []))

        def load_history():
            r = self._session().get(
                "https://api.kraken.com/0/public/OHLC",
                params={"pair": pair, "interval": 1}, timeout=self.timeout
            )
            r.raise_for_status()
            data = r.json()
            if data.get("error"):
                raise RuntimeError(str(data["error"]))
            result = data.get("result", {})
            key = next((k for k in result if k != "last"), None)
            if not key:
                raise RuntimeError("Kraken returned no OHLC")
            ts = []; px = []
            for row in result[key]:
                if isinstance(row, list) and len(row) >= 5:
                    ts.append(float(row[0])); px.append(float(row[4]))
            return np.asarray(ts, dtype=float), np.asarray(px, dtype=float)

        book = self._cached(f"kr-book:{asset}", 3.0, load_book)
        history = self._cached(f"kr-hist:{asset}", 30.0, load_history)
        return {"book": book, "history": history}

    @staticmethod
    def _compose_bundle(cb: dict[str, Any] | None, kr: dict[str, Any] | None, errors: list[str]) -> dict[str, Any]:
        result: dict[str, Any] = {"errors": errors}
        cb_book = (cb or {}).get("book") or {}
        kr_book = (kr or {}).get("book") or {}
        result.update({
            "coinbase_mid": cb_book.get("mid"),
            "coinbase_spread_bps": cb_book.get("spread_bps"),
            "coinbase_imbalance": cb_book.get("imbalance"),
            "kraken_mid": kr_book.get("mid"),
            "kraken_spread_bps": kr_book.get("spread_bps"),
            "kraken_imbalance": kr_book.get("imbalance"),
        })
        mids = [x for x in (cb_book.get("mid"), kr_book.get("mid")) if x is not None and x > 0]
        if len(mids) >= 2:
            result["exchange_dispersion_bps"] = (max(mids) / min(mids) - 1.0) * 10000.0
        else:
            result["exchange_dispersion_bps"] = 0.0

        def one_minute_return(history):
            if not history:
                return None
            ts, px = history
            if len(px) < 2:
                return None
            target = ts[-1] - 60
            idx = int(np.searchsorted(ts, target, side="left"))
            idx = min(max(idx, 0), len(px)-1)
            if idx >= len(px)-1:
                return None
            return (float(px[-1]) / float(px[idx]) - 1.0) * 10000.0

        result["coinbase_return_1m_bps"] = one_minute_return((cb or {}).get("history"))
        result["kraken_return_1m_bps"] = one_minute_return((kr or {}).get("history"))
        result["coinbase_history"] = (cb or {}).get("history")
        result["kraken_history"] = (kr or {}).get("history")
        return result

    def bundle(self, asset: str) -> dict[str, Any]:
        cb = None; kr = None; errors = []
        try:
            cb = self.coinbase(asset)
        except Exception as exc:
            errors.append(f"Coinbase: {exc}")
        try:
            kr = self.kraken(asset)
        except Exception as exc:
            errors.append(f"Kraken: {exc}")
        return self._compose_bundle(cb, kr, errors)

    def cached_public(self, asset: str) -> dict[str, Any]:
        """Return a short-lived external snapshot without initiating network I/O."""
        asset = asset.upper()
        now = time.time()
        with self.lock:
            def cached(key: str, max_age: float):
                row = self.cache.get(key)
                return row[1] if row and now - row[0] <= max_age else None

            cb_book = cached(f"cb-book:{asset}", 10.0)
            cb_history = cached(f"cb-hist:{asset}", 90.0)
            kr_book = cached(f"kr-book:{asset}", 10.0)
            kr_history = cached(f"kr-hist:{asset}", 90.0)
        cb = {"book": cb_book, "history": cb_history} if cb_book is not None or cb_history is not None else None
        kr = {"book": kr_book, "history": kr_history} if kr_book is not None or kr_history is not None else None
        result = self._compose_bundle(cb, kr, [])
        return {key: value for key, value in result.items() if not key.endswith("_history")}


class PriceLoader:
    def __init__(self, cf_stream=None):
        self.external = ExternalCryptoFeeds()
        self.cf_stream = cf_stream
        self._cf_lock = threading.Lock()
        self._cf_locks_guard = threading.Lock()
        self._cf_asset_locks: dict[str, threading.Lock] = {}
        self._cf_cache: dict[str, tuple[float, tuple[np.ndarray, np.ndarray] | None, str | None]] = {}
        self._external_refresh_lock = threading.Lock()
        self._external_refreshing: set[str] = set()
        self._external_next_refresh: dict[str, float] = {}
        self._external_refresh_semaphore = threading.BoundedSemaphore(4)

    def _stream_snapshot(self, asset: str) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, dict[str, Any]]:
        empty = np.array([], dtype=float)
        if self.cf_stream is None:
            return empty, empty, empty, empty, {"cf_snapshot_ts": time.time()}
        try:
            stream_t, stream_p = self.cf_stream.series(asset, 1800)
            stream_5hz_t, stream_5hz_p = self.cf_stream.series(asset, 1800, require_5hz=True)
            stream_meta = dict(self.cf_stream.meta(asset) or {})
        except Exception:
            return empty, empty, empty, empty, {"cf_snapshot_ts": time.time()}
        stream_meta["cf_snapshot_ts"] = time.time()
        return stream_t, stream_p, stream_5hz_t, stream_5hz_p, stream_meta

    @staticmethod
    def _fresh_source_age(meta: dict[str, Any], key: str, max_age: float = 5.0) -> bool:
        try:
            age = float(meta.get(key))
        except (TypeError, ValueError):
            return False
        return -1.0 <= age < max_age

    def _schedule_external_refresh(self, asset: str) -> None:
        if not isinstance(self.external, ExternalCryptoFeeds):
            return
        asset = asset.upper()
        now = time.monotonic()
        with self._external_refresh_lock:
            if asset in self._external_refreshing or now < self._external_next_refresh.get(asset, 0.0):
                return
            self._external_refreshing.add(asset)
            self._external_next_refresh[asset] = now + 3.0

        def refresh() -> None:
            try:
                with self._external_refresh_semaphore:
                    self.external.bundle(asset)
            finally:
                with self._external_refresh_lock:
                    self._external_refreshing.discard(asset)

        threading.Thread(target=refresh, daemon=True, name=f"crypto-external-{asset.lower()}").start()

    def _live_external_public(self, asset: str) -> dict[str, Any]:
        cached_public = getattr(self.external, "cached_public", None)
        if callable(cached_public):
            result = dict(cached_public(asset) or {})
            self._schedule_external_refresh(asset)
            return result
        # Lightweight test doubles have no cache method; retain their immediate
        # behavior while production avoids a blocking external fetch on this path.
        ext = self.external.bundle(asset)
        return {key: value for key, value in ext.items() if not key.endswith("_history")}

    def _official_cf_history(self, kalshi, asset: str) -> tuple[np.ndarray, np.ndarray, str | None]:
        asset = asset.upper()
        with self._cf_locks_guard:
            asset_lock = self._cf_asset_locks.setdefault(asset, threading.Lock())
        with asset_lock:
            with self._cf_lock:
                row = self._cf_cache.get(asset)
                if row and time.time() - row[0] <= 20.0:
                    payload, err = row[1], row[2]
                    if payload is None:
                        return np.array([], dtype=float), np.array([], dtype=float), err
                    return payload[0].copy(), payload[1].copy(), err
            try:
                raw = kalshi.cfbenchmarks_history(asset, "HOUR")
                ts, px = extract_price_series(raw)
                ts, px = resample_last_per_second(ts, px)
                if len(px) < 10:
                    raise RuntimeError(f"CF passthrough returned only {len(px)} parseable points")
                result = (ts, px)
                err = None
            except Exception as exc:
                result = None
                err = str(exc)
            with self._cf_lock:
                self._cf_cache[asset] = (time.time(), result, err)
            if result is None:
                return np.array([], dtype=float), np.array([], dtype=float), err
            return result[0].copy(), result[1].copy(), err

    def load(self, *, kalshi, event_ticker: str, asset: str) -> PriceBundle:
        # First choice: authenticated Kalshi WebSocket CF Benchmarks ticks. The
        # 5 Hz channel exists for a subset of indices; the once-per-second CF
        # RTI is still the official settlement reference for every asset.
        stream_t, stream_p, stream_5hz_t, stream_5hz_p, stream_meta = self._stream_snapshot(asset)

        # A live official CF stream is already the best underlying reference.
        # Do not queue two REST reads behind Kalshi's shared read governor before
        # using it. Cross-exchange observations still refresh independently and
        # remain part of the model state.
        try:
            stream_age = float(stream_meta.get("cf_stream_age_seconds"))
        except (TypeError, ValueError):
            stream_age = float("inf")
        try:
            stream_age_5hz = float(stream_meta.get("cf_5hz_stream_age_seconds"))
        except (TypeError, ValueError):
            stream_age_5hz = float("inf")
        exact_5hz = (
            len(stream_5hz_p) >= 25
            and bool(stream_meta.get("cf_stream_connected"))
            and stream_age_5hz < 5.0
            and self._fresh_source_age(stream_meta, "cf_5hz_source_age_seconds")
        )
        exact_live = (
            len(stream_p) >= 25
            and bool(stream_meta.get("cf_stream_connected"))
            and stream_age < 5.0
            and self._fresh_source_age(stream_meta, "cf_source_age_seconds")
        )
        if exact_5hz or exact_live:
            # Exact CF RTI must never wait on two public-exchange HTTPS calls.
            # Use the latest cached cross-exchange observations and refresh them
            # in the background, then re-snapshot CF immediately before return.
            ext_public = self._live_external_public(asset)
            stream_t, stream_p, stream_5hz_t, stream_5hz_p, stream_meta = self._stream_snapshot(asset)
            try:
                stream_age = float(stream_meta.get("cf_stream_age_seconds"))
            except (TypeError, ValueError):
                stream_age = float("inf")
            try:
                stream_age_5hz = float(stream_meta.get("cf_5hz_stream_age_seconds"))
            except (TypeError, ValueError):
                stream_age_5hz = float("inf")
            exact_5hz = (
                len(stream_5hz_p) >= 25
                and bool(stream_meta.get("cf_stream_connected"))
                and stream_age_5hz < 5.0
                and self._fresh_source_age(stream_meta, "cf_5hz_source_age_seconds")
            )
            exact_live = (
                len(stream_p) >= 25
                and bool(stream_meta.get("cf_stream_connected"))
                and stream_age < 5.0
                and self._fresh_source_age(stream_meta, "cf_source_age_seconds")
            )
            ext_public.update(stream_meta)
            if exact_5hz:
                return PriceBundle(
                    timestamps=stream_5hz_t,
                    prices=stream_5hz_p,
                    source=f"CF Benchmarks {kalshi.cf_index_id(asset)} 5Hz via Kalshi WebSocket",
                    is_proxy=False,
                    note="Exact authenticated CF Benchmarks 5 Hz stream through Kalshi.",
                    exchange=ext_public,
                    is_exact_cf_5hz=True,
                    is_exact_cf_live=True,
                )
            if exact_live:
                return PriceBundle(
                    timestamps=stream_t,
                    prices=stream_p,
                    source=f"CF Benchmarks {kalshi.cf_index_id(asset)} 1Hz via Kalshi WebSocket",
                    is_proxy=False,
                    note="Exact authenticated CF Benchmarks live RTI stream through Kalshi; one update per second.",
                    exchange=ext_public,
                    is_exact_cf_live=True,
                )

        # Second choice: exact CF Benchmarks history through Kalshi REST passthrough.
        cf_t, cf_p, cf_error = self._official_cf_history(kalshi, asset)

        kalshi_t = np.array([], dtype=float)
        kalshi_p = np.array([], dtype=float)
        live_error = None
        try:
            payload = kalshi.event_live_data(event_ticker, "15min")
            kalshi_t, kalshi_p = extract_price_series(payload)
            kalshi_t, kalshi_p = resample_last_per_second(kalshi_t, kalshi_p)
        except Exception as exc:
            live_error = str(exc)

        ext = self.external.bundle(asset)
        ext_public = {k: v for k, v in ext.items() if not k.endswith("_history")}
        ext_public.update(stream_meta)
        if len(cf_p) >= 25:
            return PriceBundle(
                timestamps=cf_t,
                prices=cf_p,
                source=f"CF Benchmarks {kalshi.cf_index_id(asset)} via Kalshi",
                is_proxy=False,
                note="Official CF Benchmarks index history through Kalshi's authenticated passthrough.",
                exchange=ext_public,
            )
        if len(kalshi_p) >= 25:
            return PriceBundle(
                timestamps=kalshi_t,
                prices=kalshi_p,
                source="Kalshi event live-data / CF RTI chart",
                is_proxy=False,
                note="Kalshi event-keyed crypto live-data; used because the CF REST passthrough was unavailable.",
                exchange=ext_public,
            )

        histories = []
        if ext.get("coinbase_history"):
            histories.append(("Coinbase Exchange", *ext["coinbase_history"]))
        if ext.get("kraken_history"):
            histories.append(("Kraken", *ext["kraken_history"]))
        for name, ts, px in histories:
            if len(px) < 10:
                continue
            ts, px = resample_last_per_second(np.asarray(ts, dtype=float), np.asarray(px, dtype=float))
            if len(kalshi_p) > 0 and kalshi_p[-1] > 0 and px[-1] > 0:
                px = px * float(kalshi_p[-1] / px[-1])
                source = f"Kalshi RTI anchor + {name} history"
            else:
                source = f"{name} spot proxy"
            return PriceBundle(
                timestamps=ts,
                prices=px,
                source=source,
                is_proxy=True,
                note="Forecast proxy only; Kalshi settles from CF Benchmarks RTI, not this exchange price.",
                exchange=ext_public,
            )

        raise RuntimeError(
            f"No usable {asset} live price history. CF Benchmarks passthrough, Kalshi live-data, "
            "and public Coinbase/Kraken fallbacks failed. "
            + " | ".join(x for x in (cf_error, live_error) if x)
        )
