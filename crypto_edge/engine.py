from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import threading
import time
from typing import Any

import numpy as np

from .config import SETTINGS, Settings
from .features import compact_features
from .forecaster import deterministic_seed, forecast_settlement_ensemble
from .jev import JevCrypto
from .contracts import contract_terms
from .kalshi import Kalshi
from .market_data import PriceLoader
from .cf_stream import CFBenchmarkStream
from .kalshi_market_stream import KalshiMarketStream
from .risk import gate
from .assets import SUPPORTED_ASSETS, asset_of_market

UTC = timezone.utc


def parse_time(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except Exception:
        return None


def asset_of(market: dict[str, Any]) -> str | None:
    return asset_of_market(market)


def _trade_metrics(trades: list[dict[str, Any]]) -> dict[str, float]:
    points: list[tuple[float, float]] = []
    for t in trades:
        price = None
        for key in ("yes_price_dollars", "price_dollars", "yes_price", "price"):
            if t.get(key) not in (None, ""):
                try:
                    price = float(t[key])
                    if price > 1.0 and price <= 100:
                        price /= 100.0
                    break
                except Exception:
                    pass
        ts = None
        for key in ("created_time", "ts", "timestamp"):
            if t.get(key):
                ts = parse_time(str(t[key]))
                if ts:
                    break
        if price is not None:
            points.append((ts or 0.0, price))
    points.sort()
    if len(points) < 2:
        return {"kalshi_trade_momentum": 0.0, "kalshi_trade_count": float(len(points))}
    first = points[max(0, len(points) - 20)][1]
    last = points[-1][1]
    return {
        "kalshi_trade_momentum": last - first,
        "kalshi_trade_count": float(len(points)),
        "kalshi_last_trade_probability": last,
    }


class CryptoEngine:
    def __init__(self, settings: Settings = SETTINGS):
        self.settings = settings
        self.k = Kalshi(settings)
        self.cf_stream = CFBenchmarkStream(self.k)
        self.market_stream = KalshiMarketStream(self.k)
        self.k.market_stream = self.market_stream
        self.loader = PriceLoader(self.cf_stream)
        self.jev = JevCrypto(settings)
        self._discovery_lock = threading.Lock()
        self._discovery_cached_at = 0.0
        self._discovery_cache: dict[str, Any] | None = None
        # Contract terms, close time, and rules are effectively immutable over a
        # scan.  Quotes still come from the live book below, never this cache.
        self._market_cache_lock = threading.RLock()
        self._market_cache: dict[str, tuple[float, dict[str, Any]]] = {}

    def _cache_market(self, market: dict[str, Any]) -> None:
        ticker = str(market.get("ticker") or "")
        if not ticker:
            return
        with self._market_cache_lock:
            self._market_cache[ticker] = (time.time(), dict(market))

    def _market_for_analysis(self, ticker: str) -> dict[str, Any]:
        ttl = max(10.0, min(60.0, float(self.settings.market_discovery_seconds) * 2.0))
        with self._market_cache_lock:
            cached = self._market_cache.get(ticker)
            if cached and time.time() - cached[0] < ttl:
                return dict(cached[1])
        market = self.k.get_market(ticker)
        self._cache_market(market)
        return market

    def start_live_feeds(self) -> None:
        self.cf_stream.start()
        self.market_stream.start()

    def set_market_stream(self, tickers: list[str]) -> None:
        self.market_stream.set_markets(tickers)
        self.market_stream.start()

    def wait_for_market_stream(self, tickers: list[str], timeout: float = 1.5) -> bool:
        return self.market_stream.wait_ready(tickers, timeout)

    def wait_for_reference_stream(self, assets: list[str], timeout: float = 6.0) -> bool:
        return self.cf_stream.wait_ready(assets, min_points=25, timeout=timeout)

    def live_feed_stats(self) -> dict[str, Any]:
        stats = self.cf_stream.stats()
        stats["kalshi_market"] = self.market_stream.stats()
        return stats

    def discover(self) -> dict[str, Any]:
        # The UI and live loop both refresh on short cadences.  Serialize and
        # briefly share this 22-series snapshot so simultaneous callers do not
        # duplicate hundreds of Kalshi reads or trip the public read limit.
        cache_seconds = min(10.0, max(2.0, float(self.settings.market_discovery_seconds) / 2.0))
        with self._discovery_lock:
            if self._discovery_cache is not None and time.time() - self._discovery_cached_at < cache_seconds:
                return self._discovery_cache

            rows: list[dict[str, Any]] = []
            errors: list[str] = []
            seen_tickers: set[str] = set()
            now = time.time()
            max_horizon = self.settings.max_market_horizon_minutes * 60
            for series in self.settings.series_list:
                if not self.settings.enable_hourly_thresholds and "15M" not in series:
                    continue
                try:
                    markets = self.k.list_markets(status="open", series_ticker=series, max_pages=1)
                except Exception as exc:
                    errors.append(f"{series}: {exc}")
                    continue
                for market in markets:
                    asset = asset_of(market)
                    if asset not in SUPPORTED_ASSETS:
                        continue
                    ticker = str(market.get("ticker") or "")
                    if not ticker or ticker in seen_tickers:
                        continue
                    close = self.k.close_time(market)
                    close_ts = parse_time(close)
                    if close_ts is None or close_ts <= now:
                        continue
                    seconds = close_ts - now
                    if seconds > max_horizon:
                        continue
                    try:
                        terms = contract_terms(market)
                    except (ValueError, TypeError, KeyError):
                        continue
                    market.setdefault("series_ticker", series)
                    self._cache_market(market)
                    strike = terms["threshold"]
                    snap = self.k.microstructure(market)
                    seen_tickers.add(ticker)
                    rows.append({
                        "ticker": ticker,
                        "event_ticker": market.get("event_ticker"),
                        "series_ticker": market.get("series_ticker") or series,
                        "exchange_index": market.get("exchange_index"),
                        "asset": asset,
                        "title": market.get("title"),
                        "subtitle": market.get("subtitle") or market.get("yes_sub_title"),
                        "threshold": strike,
                        "contract_terms": terms,
                        "close_time": close,
                        "seconds_to_close": seconds,
                        "market_type": "15m" if "15M" in series else "threshold",
                        "yes_bid": snap.get("yes_bid"),
                        "yes_ask": snap.get("yes_ask"),
                        "no_bid": snap.get("no_bid"),
                        "no_ask": snap.get("no_ask"),
                        "spread": snap.get("spread"),
                        "volume_24h": snap.get("volume_24h"),
                        "open_interest": snap.get("open_interest"),
                    })
            rows.sort(key=lambda x: (
                x["seconds_to_close"],
                x["asset"],
                abs(float(x["yes_ask"]) - 0.5) if x.get("yes_ask") is not None else 1.0,
            ))
            counts = {
                "all": len(rows),
                "fifteen": sum(1 for r in rows if r["market_type"] == "15m"),
            }
            counts.update({asset.lower(): sum(1 for r in rows if r["asset"] == asset) for asset in SUPPORTED_ASSETS})
            result = {
                "markets": rows,
                "errors": errors,
                "counts": counts,
                "supported_assets": list(SUPPORTED_ASSETS),
            }
            self._discovery_cached_at = time.time()
            self._discovery_cache = result
            return result

    def analyze(
        self,
        ticker: str,
        *,
        jev_override: dict[str, Any] | None = None,
        allow_jev: bool = True,
        min_edge: float | None = None,
    ) -> dict[str, Any]:
        market = self._market_for_analysis(ticker)
        asset = asset_of(market)
        if asset not in SUPPORTED_ASSETS:
            raise RuntimeError("Ticker is not a supported crypto market")
        event_ticker = str(market.get("event_ticker") or "")
        terms = contract_terms(market)
        threshold = terms["threshold"]
        if threshold is None:
            raise RuntimeError("Could not determine Kalshi target price")
        close = self.k.close_time(market)
        expiry = parse_time(close)
        if expiry is None:
            raise RuntimeError("Market has no usable expiration time")
        market_snap = self.k.market_snapshot(market, include_book=True)
        market_snapshot_ts = time.time()
        trade_metrics = self.market_stream.trade_metrics(ticker)
        if not trade_metrics.get("kalshi_trade_count") and market_snap.get("quote_source") != "kalshi_ws_orderbook":
            trade_metrics = _trade_metrics(self.k.trades(ticker, limit=100))
        bundle = self.loader.load(kalshi=self.k, event_ticker=event_ticker, asset=asset)
        now = time.time()
        remaining = max(0.0, expiry - now)
        features = compact_features(
            bundle.timestamps,
            bundle.prices,
            threshold,
            exchange=bundle.exchange,
            kalshi_market=market_snap,
        )
        features.update(trade_metrics)
        features.update(self.market_stream.quote_features(ticker))
        seed = deterministic_seed(ticker, int(expiry), round(float(bundle.prices[-1]), 8))
        forecast = forecast_settlement_ensemble(
            timestamps=bundle.timestamps,
            prices=bundle.prices,
            threshold=threshold,
            expiry_epoch=expiry,
            paths=self.settings.monte_carlo_paths,
            seed=seed,
            now_epoch=now,
            strike_type=terms["strike_type"],
            cap_strike=terms["cap_strike"],
        )
        state = {
            "asset": asset,
            "ticker": ticker,
            "event_ticker": event_ticker,
            "series_ticker": market.get("series_ticker"),
            "threshold": threshold,
            "seconds_to_expiry": remaining,
            "contract_terms": terms,
            "settlement_rule": market.get("rules_primary"),
            "settlement_rule_details": market.get("rules_secondary"),
            "price_data": {
                "latest": float(bundle.prices[-1]),
                "source": bundle.source,
                "is_proxy_for_cf_rti": bundle.is_proxy,
                "is_exact_cf_5hz": bundle.is_exact_cf_5hz,
                "is_exact_cf_live": bundle.is_exact_cf_live,
                "cf_stream_age_seconds": bundle.exchange.get("cf_stream_age_seconds"),
                "cf_source_age_seconds": bundle.exchange.get("cf_source_age_seconds"),
                "cf_5hz_stream_age_seconds": bundle.exchange.get("cf_5hz_stream_age_seconds"),
                "cf_5hz_source_age_seconds": bundle.exchange.get("cf_5hz_source_age_seconds"),
                "cf_stream_connected": bundle.exchange.get("cf_stream_connected"),
                "cf_snapshot_ts": bundle.exchange.get("cf_snapshot_ts"),
                "market_snapshot_ts": market_snapshot_ts,
                "note": bundle.note,
                "points": len(bundle.prices),
            },
            "input_snapshot": {
                "state_snapshot_ts": now,
                "market_snapshot_ts": market_snapshot_ts,
                "cf_snapshot_ts": bundle.exchange.get("cf_snapshot_ts"),
            },
            "multi_exchange": bundle.exchange,
            "features": features,
            "quant_ensemble": forecast.to_dict(),
            "kalshi_market": market_snap,
            "recent_kalshi_trade_features": trade_metrics,
            "swing_contract": {
                "horizon_seconds": 180,
                "target_move_probability_points": self.settings.swing_target_move,
                "stop_move_probability_points": self.settings.swing_stop_move,
                "purpose": "buy a contract and exit before settlement if its executable bid rises enough",
            },
        }

        if jev_override is not None:
            jev = jev_override
        elif allow_jev:
            jev = self.jev.analyze(state)
        else:
            jev = None

        quant_p = float(forecast.p_above)
        jev_p = float(jev.get("p_above")) if jev else quant_p
        reliability = float(jev.get("data_reliability")) if jev and jev.get("data_reliability") is not None else 2.0
        setup = float(jev.get("setup_quality")) if jev and jev.get("setup_quality") is not None else 2.0
        quant_only = bool(jev and jev.get("_quant_only"))
        weight = min(0.55, max(0.05, self.settings.jev_weight)) if jev and not quant_only else 0.0
        if jev and jev.get("_age_seconds") is not None:
            age_factor = max(0.25, 1.0 - float(jev.get("_age_seconds", 0.0)) / 1800.0)
            weight *= age_factor
        if jev and jev.get("_spot_move_bps") is not None:
            move_factor = max(0.25, 1.0 - abs(float(jev.get("_spot_move_bps", 0.0))) / 80.0)
            weight *= move_factor
        weight *= min(1.0, max(0.35, (reliability + 1.0) / 5.0))
        if bundle.is_proxy:
            weight *= 0.7
        if jev and jev.get("preferred_action") == "wait":
            weight *= 0.55
        if (
            jev
            and not quant_only
            and setup >= 3.0
            and reliability >= 3.0
            and jev.get("preferred_action") in {"buy_yes", "buy_no"}
        ):
            # A clean Jev read is half the decision, not a small nudge on the quant number.
            weight = max(weight, 0.50)
        weight = min(0.55, weight)
        model_only = (1.0 - weight) * quant_p + weight * jev_p

        # The executable prediction market is itself a high-value forecast.  The
        # old engine ignored it and repeatedly treated large model/market gaps as
        # free edge.  Use the two-sided midpoint as a prior, with more weight when
        # Jev says wait, setup quality is weak, or the two external models disagree.
        yes_bid = market_snap.get("yes_bid")
        yes_ask = market_snap.get("yes_ask")
        no_bid = market_snap.get("no_bid")
        no_ask = market_snap.get("no_ask")
        market_yes: float | None = None
        if yes_bid is not None and yes_ask is not None:
            market_yes = (float(yes_bid) + float(yes_ask)) / 2.0
        elif no_bid is not None and no_ask is not None:
            market_yes = 1.0 - (float(no_bid) + float(no_ask)) / 2.0
        market_weight = 0.0
        if market_yes is not None and 0.0 < market_yes < 1.0:
            market_weight = 0.45
            if jev and jev.get("preferred_action") == "wait":
                market_weight = max(market_weight, 0.58)
            if setup < 2.0:
                market_weight = max(market_weight, 0.58)
            if abs(quant_p - jev_p) > 0.20:
                market_weight = max(market_weight, 0.65)
        blended = market_weight * float(market_yes or 0.5) + (1.0 - market_weight) * model_only
        effective_jev_weight = (1.0 - market_weight) * weight

        age = float(features.get("last_sample_age_seconds", 999.0))
        minimum_edge = self.settings.min_robust_edge if min_edge is None else max(0.0, float(min_edge))
        yes_gate = gate(
            side_probability=blended,
            ask=market_snap.get("yes_ask"),
            quant_probability=quant_p,
            jev_probability=jev_p,
            spread=market_snap.get("spread"),
            data_proxy=bundle.is_proxy,
            data_age_seconds=age,
            setup_quality=setup,
            reliability_score=reliability,
            fee_coeff=self.settings.kalshi_fee_coeff,
            min_edge=minimum_edge,
        )
        no_gate = gate(
            side_probability=1.0 - blended,
            ask=market_snap.get("no_ask"),
            quant_probability=1.0 - quant_p,
            jev_probability=1.0 - jev_p,
            spread=market_snap.get("spread"),
            data_proxy=bundle.is_proxy,
            data_age_seconds=age,
            setup_quality=setup,
            reliability_score=reliability,
            fee_coeff=self.settings.kalshi_fee_coeff,
            min_edge=minimum_edge,
        )
        best_side, best_gate = max(
            (("yes", yes_gate), ("no", no_gate)),
            key=lambda item: -999 if item[1].get("robust_edge") is None else float(item[1]["robust_edge"]),
        )
        preferred = jev.get("preferred_action") if jev else None
        action_match = preferred in {f"buy_{best_side}", None}
        if preferred == "wait":
            action_match = False

        snapshot_id = hashlib.sha256(
            f"{ticker}|{int(now)}|{round(float(bundle.prices[-1]), 4)}|{jev.get('id') if jev else ''}".encode()
        ).hexdigest()[:12].upper()
        history = [
            {"t": float(t), "p": float(p)}
            for t, p in zip(bundle.timestamps[-240:], bundle.prices[-240:])
        ]
        return {
            "snapshot_id": snapshot_id,
            "created_ts": now,
            "created_at": datetime.fromtimestamp(now, UTC).isoformat(),
            "ticker": ticker,
            "event_ticker": event_ticker,
            "series_ticker": market.get("series_ticker"),
            "title": market.get("title"),
            "subtitle": market.get("yes_sub_title") or market.get("subtitle"),
            "market_type": "15m" if "15M" in str(market.get("series_ticker") or ticker).upper() else "threshold",
            "asset": asset,
            "threshold": threshold,
            "close_time": close,
            "contract_terms": terms,
            "expiry_epoch": expiry,
            "seconds_to_expiry": remaining,
            "market": market_snap,
            "price": {
                "latest": float(bundle.prices[-1]),
                "source": bundle.source,
                "proxy": bundle.is_proxy,
                "exact_cf_5hz": bundle.is_exact_cf_5hz,
                "exact_cf_live": bundle.is_exact_cf_live,
                "cf_stream_age_seconds": bundle.exchange.get("cf_stream_age_seconds"),
                "cf_source_age_seconds": bundle.exchange.get("cf_source_age_seconds"),
                "cf_5hz_stream_age_seconds": bundle.exchange.get("cf_5hz_stream_age_seconds"),
                "cf_5hz_source_age_seconds": bundle.exchange.get("cf_5hz_source_age_seconds"),
                "cf_stream_connected": bundle.exchange.get("cf_stream_connected"),
                "cf_snapshot_ts": bundle.exchange.get("cf_snapshot_ts"),
                "market_snapshot_ts": market_snapshot_ts,
                "note": bundle.note,
                "points": len(bundle.prices),
            },
            "exchange": bundle.exchange,
            "features": features,
            "forecast": forecast.to_dict(),
            "quant_p_above": quant_p,
            "jev": jev,
            "jev_p_above": jev_p if jev else None,
            "jev_weight_used": effective_jev_weight,
            "market_p_above": market_yes,
            "market_weight_used": market_weight,
            "model_p_above": blended,
            "yes_gate": yes_gate,
            "no_gate": no_gate,
            "best_side": best_side,
            "best_gate": best_gate,
            "preferred_action_match": action_match,
            "history": history,
            "model_state": state,
            "state_digest": {
                "regime": jev.get("regime") if jev else None,
                "setup_quality": setup,
                "data_reliability": reliability,
                "adverse_move_risk": jev.get("adverse_move_risk") if jev else None,
                "preferred_action": jev.get("preferred_action") if jev else None,
                "scalp_action": jev.get("scalp_action") if jev else None,
                "yes_swing_probability": jev.get("yes_swing_probability") if jev else None,
                "no_swing_probability": jev.get("no_swing_probability") if jev else None,
                "swing_probabilities": jev.get("swing_probabilities") if jev else None,
                "swing_outcomes": jev.get("swing_outcomes") if jev else None,
            },
        }
