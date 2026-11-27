from __future__ import annotations

from typing import Any
import time
import numpy as np

PRICE_KEYS = (
    "price", "value", "close", "last", "index_price", "reference_price",
    "rti", "brti", "ethusd_rti", "y"
)
TIME_KEYS = ("timestamp", "ts", "time", "datetime", "date", "x")


def _number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        x = float(value)
        return x if np.isfinite(x) else None
    if isinstance(value, str):
        try:
            x = float(value.strip().replace(",", "").replace("$", "").replace("%", ""))
            return x if np.isfinite(x) else None
        except ValueError:
            return None
    return None


def _epoch(value: Any) -> float | None:
    if isinstance(value, (int, float)):
        x = float(value)
        if x > 1e12:
            x /= 1000.0
        elif x > 1e10:
            x /= 1000.0
        return x if x > 1e8 else None
    if isinstance(value, str):
        try:
            return _epoch(float(value))
        except ValueError:
            pass
        try:
            from datetime import datetime
            return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None
    return None


def extract_price_series(payload: Any) -> tuple[np.ndarray, np.ndarray]:
    """Parse product-specific Kalshi live-data shapes without assuming one schema."""
    pairs: list[tuple[float, float]] = []

    def walk(node: Any):
        if isinstance(node, dict):
            time_array = None
            price_array = None
            for key in ("timestamps", "times", "x"):
                if isinstance(node.get(key), list):
                    time_array = node[key]
                    break
            for key in ("prices", "values", "y"):
                if isinstance(node.get(key), list):
                    price_array = node[key]
                    break
            if time_array is not None and price_array is not None and len(time_array) == len(price_array):
                for raw_t, raw_p in zip(time_array, price_array):
                    t = _epoch(raw_t)
                    p = _number(raw_p)
                    if t is not None and p is not None and p > 0:
                        pairs.append((t, p))

            ts = None
            px = None
            for key in TIME_KEYS:
                if key in node:
                    candidate = _epoch(node[key])
                    if candidate is not None:
                        ts = candidate
                        break
            for key in PRICE_KEYS:
                if key in node:
                    candidate = _number(node[key])
                    if candidate is not None and candidate > 0:
                        px = candidate
                        break
            if ts is not None and px is not None:
                pairs.append((ts, px))
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            if len(node) >= 2 and not isinstance(node[0], (dict, list)) and not isinstance(node[1], (dict, list)):
                t = _epoch(node[0])
                p = _number(node[1])
                if t is not None and p is not None and p > 0 and _epoch(node[1]) is None:
                    pairs.append((t, p))
            for item in node:
                walk(item)

    walk(payload)
    if not pairs:
        return np.array([], dtype=float), np.array([], dtype=float)

    unique: dict[float, float] = {}
    for t, p in pairs:
        unique[round(float(t), 3)] = float(p)
    keys = sorted(unique)
    ts = np.asarray(keys, dtype=float)
    px = np.asarray([unique[k] for k in keys], dtype=float)
    if len(px) > 4:
        med = float(np.median(px))
        keep = (px > med * 0.25) & (px < med * 4.0)
        ts, px = ts[keep], px[keep]
    return ts, px


def resample_last_per_second(ts: np.ndarray, px: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    if len(ts) == 0:
        return ts, px
    buckets: dict[int, tuple[float, float]] = {}
    for t, p in zip(ts, px):
        second = int(float(t))
        prev = buckets.get(second)
        if prev is None or t >= prev[0]:
            buckets[second] = (float(t), float(p))
    secs = np.asarray(sorted(buckets), dtype=float)
    vals = np.asarray([buckets[int(s)][1] for s in secs], dtype=float)
    return secs, vals


def _rsi(prices: np.ndarray, period: int = 14) -> float:
    if len(prices) < period + 1:
        return 50.0
    delta = np.diff(prices[-(period + 1):])
    gains = np.clip(delta, 0, None)
    losses = np.clip(-delta, 0, None)
    avg_gain = float(np.mean(gains))
    avg_loss = float(np.mean(losses))
    if avg_loss <= 1e-12:
        return 100.0 if avg_gain > 0 else 50.0
    rs = avg_gain / avg_loss
    return 100.0 - 100.0 / (1.0 + rs)


def compact_features(
    timestamps: np.ndarray,
    prices: np.ndarray,
    threshold: float,
    *,
    exchange: dict[str, Any] | None = None,
    kalshi_market: dict[str, Any] | None = None,
) -> dict[str, float]:
    if len(prices) == 0:
        return {}
    latest = float(prices[-1])

    def ret(seconds: int) -> float:
        if len(timestamps) >= 2:
            target = float(timestamps[-1]) - seconds
            idx = int(np.searchsorted(timestamps, target, side="left"))
            idx = min(max(idx, 0), len(prices) - 1)
            if idx < len(prices) - 1:
                return float(prices[-1] / prices[idx] - 1.0)
        if len(prices) > seconds:
            return float(prices[-1] / prices[-1 - seconds] - 1.0)
        return 0.0

    log_returns = np.diff(np.log(prices)) if len(prices) > 1 else np.array([], dtype=float)
    sigma = float(np.std(log_returns[-300:], ddof=1)) if len(log_returns) >= 2 else 0.0
    recent = prices[-min(90, len(prices)):]
    x = np.arange(len(recent), dtype=float)
    slope_bps = float(np.polyfit(x, recent, 1)[0] / latest * 10000.0) if len(recent) >= 3 else 0.0
    fast = float(np.mean(prices[-min(15, len(prices)):]))
    slow = float(np.mean(prices[-min(60, len(prices)):]))

    result = {
        "latest_reference_price": latest,
        "distance_to_threshold": latest - threshold,
        "distance_to_threshold_bps": (latest / threshold - 1.0) * 10000.0,
        "return_5s_bps": ret(5) * 10000.0,
        "return_15s_bps": ret(15) * 10000.0,
        "return_30s_bps": ret(30) * 10000.0,
        "return_60s_bps": ret(60) * 10000.0,
        "return_300s_bps": ret(300) * 10000.0,
        "realized_sigma_sample_bps": sigma * 10000.0,
        "short_slope_bps_per_sample": slope_bps,
        "fast_slow_bps": (fast / slow - 1.0) * 10000.0 if slow else 0.0,
        "rsi_14": _rsi(prices, 14),
        "last_sample_age_seconds": max(0.0, time.time() - float(timestamps[-1])) if len(timestamps) else 999.0,
        "num_reference_points": float(len(prices)),
    }
    exchange = exchange or {}
    # Timestamp windows keep 1 Hz and 5 Hz feeds comparable. These describe
    # observed stretch/recovery, not calibrated probabilities of future profit.
    for seconds in (15, 60, 300):
        mask = timestamps >= float(timestamps[-1]) - seconds
        window = prices[mask]
        if len(window) < 2:
            continue
        low, high = float(np.min(window)), float(np.max(window))
        mean, std = float(np.mean(window)), float(np.std(window))
        result[f"range_{seconds}s_bps"] = (high / low - 1) * 10000
        result[f"range_position_{seconds}s"] = (latest - low) / (high - low) if high > low else .5
        result[f"zscore_{seconds}s"] = (latest - mean) / std if std > 0 else 0.0
        result[f"recovery_from_low_{seconds}s_bps"] = (latest / low - 1) * 10000
        result[f"pullback_from_high_{seconds}s_bps"] = (latest / high - 1) * 10000
        result[f"coverage_{seconds}s"] = min(float(seconds), float(timestamps[-1] - timestamps[mask][0]))
    for key in (
        "coinbase_mid", "kraken_mid", "exchange_dispersion_bps", "coinbase_spread_bps",
        "kraken_spread_bps", "coinbase_imbalance", "kraken_imbalance",
        "coinbase_return_1m_bps", "kraken_return_1m_bps", "cf_latest", "cf_avg_60s",
        "cf_final_minute_avg", "cf_stream_age_seconds"
    ):
        if exchange.get(key) is not None:
            result[key] = float(exchange[key])
    market = kalshi_market or {}
    for key in (
        "yes_bid", "yes_ask", "no_bid", "no_ask", "spread", "book_imbalance",
        "yes_bid_size", "no_bid_size", "yes_ask_size", "no_ask_size",
        "volume_24h", "open_interest", "liquidity", "quote_exchange_ts_ms",
        "quote_rx_ns", "quote_event_age_ms", "book_sequence"
    ):
        if market.get(key) is not None:
            result[f"kalshi_{key}"] = float(market[key])
    return result
