from __future__ import annotations

from dataclasses import dataclass, asdict
import hashlib
import math
import time
from typing import Any

import numpy as np
from .contracts import yes_payoff


@dataclass
class EnsembleForecast:
    p_above: float
    mean: float
    p05: float
    p50: float
    p95: float
    latest: float
    drift_per_second: float
    sigma_per_sqrt_second: float
    horizon_seconds: float
    model_probabilities: dict[str, float]
    model_weights: dict[str, float]
    observed_settlement_points: int
    paths: int
    seed: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def deterministic_seed(*parts: Any) -> int:
    raw = "|".join(str(x) for x in parts).encode("utf-8")
    return int(hashlib.sha256(raw).hexdigest()[:8], 16)


def _return_stats(ts: np.ndarray, prices: np.ndarray) -> tuple[float, float, np.ndarray]:
    if len(prices) < 3:
        return 0.0, 0.00003, np.array([], dtype=float)
    dt = np.diff(ts)
    r = np.diff(np.log(prices))
    mask = (dt > 0) & (dt <= 300) & np.isfinite(dt) & np.isfinite(r)
    dt = dt[mask]; r = r[mask]
    if len(r) < 2:
        return 0.0, 0.00003, np.array([], dtype=float)

    per_sec = r / np.sqrt(dt)
    med = float(np.median(per_sec))
    mad = float(np.median(np.abs(per_sec - med)))
    if mad > 0:
        keep = np.abs(per_sec - med) / (1.4826 * mad) < 8.0
        if keep.sum() >= 3:
            dt = dt[keep]; r = r[keep]; per_sec = per_sec[keep]

    recent = min(len(r), 120)
    raw_drift = float(np.average(r[-recent:] / dt[-recent:]))
    drift = 0.08 * raw_drift
    centered = r - drift * dt
    variance_rate = float(np.mean((centered ** 2) / dt))
    sigma = max(math.sqrt(max(variance_rate, 0.0)), 0.000003)
    standardized = centered / np.maximum(sigma * np.sqrt(dt), 1e-12)
    standardized = standardized[np.isfinite(standardized)]
    return drift, sigma, standardized


def _last_tick_per_second(ts: np.ndarray, prices: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Normalize a 1-5 Hz RTI stream to the one observation/second settlement clock.

    The CF feed can deliver five ticks in a second.  Counting all five observed
    ticks but only one simulated future tick per second overweights the observed
    part of the final-minute average.  Keep the last tick in each UTC second so
    observed and simulated settlement samples use the same clock.
    """
    if len(ts) == 0:
        return ts, prices
    buckets: dict[int, tuple[float, float]] = {}
    for raw_t, raw_p in zip(ts, prices):
        second = int(float(raw_t))
        previous = buckets.get(second)
        if previous is None or float(raw_t) >= previous[0]:
            buckets[second] = (float(raw_t), float(raw_p))
    seconds = sorted(buckets)
    return (
        np.asarray([buckets[s][0] for s in seconds], dtype=float),
        np.asarray([buckets[s][1] for s in seconds], dtype=float),
    )


def _simulate_component(
    *,
    latest: float,
    drift: float,
    sigma: float,
    remaining: float,
    paths: int,
    rng: np.random.Generator,
    kind: str,
    empirical_z: np.ndarray,
    observed_prefix: np.ndarray,
) -> np.ndarray:
    settlement_future = max(1, int(math.ceil(min(60.0, remaining))))
    pre = max(0.0, remaining - 60.0)

    if kind == "gaussian":
        start_z = rng.standard_normal(paths)
    elif kind == "heavy_tail":
        df = 5.0
        start_z = rng.standard_t(df, size=paths) * math.sqrt((df - 2.0) / df)
    else:
        if len(empirical_z) >= 8:
            start_z = rng.choice(empirical_z, size=paths, replace=True)
        else:
            start_z = rng.standard_normal(paths)

    log_start = math.log(latest)
    if pre > 0:
        log_start = (
            log_start
            + (drift - 0.5 * sigma * sigma) * pre
            + sigma * math.sqrt(pre) * start_z
        )
        start = np.exp(log_start)
    else:
        start = np.full(paths, latest, dtype=float)

    if kind == "heavy_tail":
        df = 5.0
        z = rng.standard_t(df, size=(paths, settlement_future)) * math.sqrt((df - 2.0) / df)
    elif kind == "bootstrap" and len(empirical_z) >= 8:
        z = rng.choice(empirical_z, size=(paths, settlement_future), replace=True)
    else:
        z = rng.standard_normal((paths, settlement_future))

    inc = (drift - 0.5 * sigma * sigma) + sigma * z
    future = start[:, None] * np.exp(np.cumsum(inc, axis=1))

    if remaining > 60:
        return future[:, -60:].mean(axis=1)

    prefix_sum = float(observed_prefix.sum()) if len(observed_prefix) else 0.0
    count = len(observed_prefix) + settlement_future
    return (prefix_sum + future.sum(axis=1)) / max(count, 1)


def forecast_settlement_ensemble(
    *,
    timestamps: np.ndarray,
    prices: np.ndarray,
    threshold: float,
    expiry_epoch: float,
    paths: int = 12000,
    seed: int | None = None,
    now_epoch: float | None = None,
    strike_type: str = "greater_or_equal",
    cap_strike: float | None = None,
) -> EnsembleForecast:
    if len(prices) == 0:
        raise ValueError("No reference-price data")
    now = float(now_epoch if now_epoch is not None else time.time())
    remaining = max(0.0, float(expiry_epoch) - now)
    latest = float(prices[-1])
    drift, sigma, empirical_z = _return_stats(timestamps, prices)
    seed = int(seed if seed is not None else deterministic_seed(latest, threshold, int(expiry_epoch)))
    rng = np.random.default_rng(seed)

    settlement_start = float(expiry_epoch) - 60.0
    observed_mask = (timestamps >= settlement_start) & (timestamps < min(now, expiry_epoch))
    observed_ts = np.asarray(timestamps[observed_mask], dtype=float)
    observed_px = np.asarray(prices[observed_mask], dtype=float)
    _, observed = _last_tick_per_second(observed_ts, observed_px)
    observed = np.asarray(observed[-60:], dtype=float)

    if remaining <= 0:
        values = observed if len(observed) else np.asarray([latest], dtype=float)
        result = float(np.mean(values))
        p = float(yes_payoff(result, threshold, strike_type, cap_strike))
        return EnsembleForecast(
            p, result, result, result, result, latest, drift, sigma, remaining,
            {"gaussian": p, "bootstrap": p, "heavy_tail": p},
            {"gaussian": 0.45, "bootstrap": 0.35, "heavy_tail": 0.20},
            len(values), 1, seed,
        )

    weights = {"gaussian": 0.45, "bootstrap": 0.35, "heavy_tail": 0.20}
    path_counts = {
        "gaussian": max(1000, int(paths * weights["gaussian"])),
        "bootstrap": max(800, int(paths * weights["bootstrap"])),
        "heavy_tail": max(600, paths - max(1000, int(paths * weights["gaussian"])) - max(800, int(paths * weights["bootstrap"]))),
    }
    arrays: dict[str, np.ndarray] = {}
    probabilities: dict[str, float] = {}
    for kind in ("gaussian", "bootstrap", "heavy_tail"):
        arr = _simulate_component(
            latest=latest,
            drift=drift,
            sigma=sigma,
            remaining=remaining,
            paths=path_counts[kind],
            rng=rng,
            kind=kind,
            empirical_z=empirical_z,
            observed_prefix=observed,
        )
        arrays[kind] = arr
        probabilities[kind] = float(np.mean(yes_payoff(arr, threshold, strike_type, cap_strike)))

    combined = np.concatenate([arrays["gaussian"], arrays["bootstrap"], arrays["heavy_tail"]])
    q = np.quantile(combined, [0.05, 0.50, 0.95])
    p_above = sum(weights[k] * probabilities[k] for k in weights)
    return EnsembleForecast(
        p_above=float(p_above),
        mean=float(np.mean(combined)),
        p05=float(q[0]),
        p50=float(q[1]),
        p95=float(q[2]),
        latest=latest,
        drift_per_second=drift,
        sigma_per_sqrt_second=sigma,
        horizon_seconds=remaining,
        model_probabilities=probabilities,
        model_weights=weights,
        observed_settlement_points=int(len(observed)),
        paths=int(len(combined)),
        seed=seed,
    )
