"""Exchange-wide discovery and evidence checks for a future multi-domain scalp bot.

This module records shadow decisions only. Its observations do not establish a
positive trading edge, and no method here submits an exchange order.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
import math
import time
from typing import Any

from .engine import parse_time
from .opportunities import number
from .risk import estimated_taker_fee


@dataclass
class Universe:
    """Rotate through all open-market pages without letting combos starve singles."""

    kalshi: Any
    watch_limit: int = 64
    candidates: dict[str, dict[str, Any]] = field(default_factory=dict)
    cursors: dict[str, str] = field(default_factory=lambda: {"standard": "", "all": ""})
    pages: Counter = field(default_factory=Counter)
    seen: Counter = field(default_factory=Counter)
    rejected: Counter = field(default_factory=Counter)
    sweeps: Counter = field(default_factory=Counter)
    last_page_ts: float = 0.0

    @staticmethod
    def preliminary(market: dict[str, Any], now: float | None = None) -> tuple[float, str]:
        now = time.time() if now is None else now
        if str(market.get("market_type") or "binary") != "binary":
            return 0.0, "scalar contract requires a different executor"
        if market.get("is_provisional"):
            return 0.0, "provisional market"
        if market.get("mve_selected_legs") or market.get("mve_collection_ticker"):
            return 0.0, "combo needs leg-specific fees and execution"
        if not market.get("event_ticker") or not market.get("rules_primary"):
            return 0.0, "missing event or settlement rules"
        close = parse_time(market.get("close_time"))
        if close is None or close-now < 120:
            return 0.0, "too close to contract close"
        bid, ask = number(market.get("yes_bid_dollars")), number(market.get("yes_ask_dollars"))
        depth = number(market.get("yes_ask_size_fp"), 0.0)
        volume = number(market.get("volume_24h_fp"), 0.0)
        if not 0.08 <= bid <= ask <= 0.92 or ask-bid > 0.04:
            return 0.0, "untradeable price or wide spread"
        if depth < 5 or volume < 20:
            return 0.0, "too little visible depth or recent volume"
        # Liquidity priority is only for choosing which books to observe live.
        # It is not a return forecast; the live-book and evidence gates follow.
        previous = number(market.get("previous_yes_bid_dollars"), bid)
        move = abs(bid-previous) if math.isfinite(previous) else 0.0
        score = (min(volume, 10000)**0.5 * min(depth, 100)**0.5
                 * (1 + min(move, .2)*5) / (.01 + ask-bid))
        return score, ""

    def scan(self, pages_per_lane: int = 1) -> dict[str, Any]:
        for lane in ("standard", "all"):
            for _ in range(max(1, int(pages_per_lane))):
                rows, cursor = self.kalshi.market_page(
                    cursor=self.cursors[lane], mve_filter="exclude" if lane == "standard" else None)
                self.pages[lane] += 1
                self.seen[lane] += len(rows)
                self.last_page_ts = time.time()
                for market in rows:
                    ticker = str(market.get("ticker") or "")
                    if not ticker:
                        continue
                    score, reason = self.preliminary(market)
                    if reason:
                        self.rejected[reason] += 1
                    else:
                        self.candidates[ticker] = {**market, "_watch_score": score,
                                                   "_seen_ts": self.last_page_ts}
                self.cursors[lane] = cursor
                if not cursor:
                    self.sweeps[lane] += 1
                    break
        self._prune()
        return self.status()

    def _prune(self):
        now = time.time()
        self.candidates = {k: v for k, v in self.candidates.items()
                           if now-float(v["_seen_ts"]) < 1800
                           and (parse_time(v.get("close_time")) or 0) > now+120}
        if len(self.candidates) > 512:
            ranked = self.watchlist(512)
            self.candidates = {m["ticker"]: m for m in ranked}

    def watchlist(self, limit: int | None = None) -> list[dict[str, Any]]:
        # Do not spend the entire WebSocket budget on one event/series.
        chosen = []
        per_series: Counter = Counter()
        for market in sorted(self.candidates.values(),
                             key=lambda m: (-float(m["_watch_score"]), str(m["ticker"]))):
            family = series_ticker(market)
            if per_series[family] >= 3:
                continue
            chosen.append(market)
            per_series[family] += 1
            if len(chosen) >= (limit or self.watch_limit):
                break
        return chosen

    def status(self) -> dict[str, Any]:
        return {"pages": dict(self.pages), "markets_seen": dict(self.seen),
                "completed_sweeps": dict(self.sweeps), "candidates": len(self.candidates),
                "watchlist": [{"ticker": m["ticker"], "score": round(m["_watch_score"], 2),
                               "title": m.get("title"), "volume_24h": m.get("volume_24h_fp")}
                              for m in self.watchlist()],
                "rejected": dict(self.rejected), "last_page_ts": self.last_page_ts,
                "coverage": "Paginated scan in progress" if not all(self.sweeps.get(lane, 0) for lane in self.cursors)
                            else "At least one full sweep of each lane completed"}


def series_ticker(market: dict[str, Any]) -> str:
    return str(market.get("series_ticker") or str(market.get("ticker") or "").split("-", 1)[0])


def effective_fee_coefficient(market: dict[str, Any], series: dict[str, Any],
                              event: dict[str, Any] | None = None) -> float | None:
    """Only support the quadratic taker schedule with an explicit multiplier.

    Maker-fee series have the same taker formula; this scout models marketable
    entry and exit orders only, never a resting maker fill.
    """
    event = event or {}
    kind = event.get("fee_type_override") or series.get("fee_type")
    multiplier = event.get("fee_multiplier_override")
    if multiplier is None:
        multiplier = series.get("fee_multiplier")
    try:
        m = float(multiplier)
    except (TypeError, ValueError):
        return None
    if kind not in {"quadratic", "quadratic_with_maker_fees"} or not math.isfinite(m) or m < 0:
        return None
    return .07 * m


def _parse_timestamp(value: Any) -> float | None:
    if isinstance(value, (int, float)):
        t = float(value)
        if t > 1e12:
            t /= 1000
        return t if 1e9 < t < 1e11 else None
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
        except ValueError:
            try:
                return _parse_timestamp(float(value))
            except ValueError:
                return None
    return None


def latest_source_timestamp(value: Any, depth: int = 0) -> float | None:
    if depth > 8:
        return None
    stamps = []
    if isinstance(value, dict):
        for key, item in value.items():
            if key.lower() in {"timestamp", "timestamp_ms", "ts", "ts_ms", "t", "open_ts_ms", "observed_at", "wall_clock",
                               "updated_at", "source_timestamp", "source_ts", "time"}:
                parsed = _parse_timestamp(item)
                if parsed is not None:
                    stamps.append(parsed)
            if isinstance(item, (dict, list)):
                nested = latest_source_timestamp(item, depth+1)
                if nested is not None:
                    stamps.append(nested)
    elif isinstance(value, list):
        for item in value[-20:]:
            nested = latest_source_timestamp(item, depth+1)
            if nested is not None:
                stamps.append(nested)
    return max(stamps) if stamps else None


def compact_live_data(value: Any, depth: int = 0) -> Any:
    """Keep recent causal observations inside Jev's short context window."""
    if depth > 8:
        return "nested data omitted"
    if isinstance(value, list):
        recent = [compact_live_data(item,depth+1) for item in value[-120:]]
        return {"total_count":len(value),"recent":recent} if len(value) > 120 else recent
    if isinstance(value, dict):
        return {str(key):compact_live_data(item,depth+1) for key,item in value.items()}
    if isinstance(value, str) and len(value) > 2000:
        return value[:2000]+"…"
    return value


def compact_game_stats(payload: dict[str, Any], milestone: dict[str, Any]) -> dict[str, Any] | None:
    """Keep only recent, timestamped scoreboard plays from Kalshi game stats."""
    pbp = payload.get("pbp") or {}
    observations = []
    for period in pbp.get("periods") or []:
        if not isinstance(period, dict):
            continue
        period_name = (period.get("period_name") or period.get("name")
                       or period.get("period_number") or period.get("number") or period.get("period"))
        for event in period.get("events") or []:
            if not isinstance(event, dict):
                continue
            for play in event.get("plays") or [event]:
                if not isinstance(play, dict):
                    continue
                stamp = latest_source_timestamp({k: play.get(k) for k in (
                    "wall_clock", "timestamp", "ts", "updated_at")})
                if stamp is None or play.get("home_points") is None or play.get("away_points") is None:
                    continue
                observations.append((stamp, {"observed_at":stamp,"period":period_name,
                    "clock":play.get("clock"),"home_points":play.get("home_points"),
                    "away_points":play.get("away_points"),"description":str(play.get("description") or "")[:300],
                    "type":play.get("type")}))
    if not observations:
        return None
    observations.sort(key=lambda row:row[0])
    return {"type":"game_stats", "is_historical":False,
            "details":{"milestone":{"id":milestone.get("id"),"title":milestone.get("title"),
                                      "type":milestone.get("type"),"source_ids":milestone.get("source_ids")},
                       "recent_score_plays":[row[1] for row in observations[-20:]]}}


def evidence_gate(market: dict[str, Any], series: dict[str, Any],
                  live_data: dict[str, Any], now: float | None = None,
                  event: dict[str, Any] | None = None) -> list[str]:
    now = time.time() if now is None else now
    reasons = []
    if not market.get("rules_primary") or not series.get("settlement_sources"):
        reasons.append("Settlement rule or authoritative source missing")
    # Kalshi marks scheduled crypto contracts can_close_early even when no
    # event-triggered condition is listed. Explicit early-close triggers (for
    # example a winner being declared) are material during a scalp horizon.
    if market.get("can_close_early") and market.get("early_close_condition"):
        reasons.append("Event-triggered early close is possible")
    row = live_data.get("live_data") or {}
    if row.get("is_historical") is not False or not row.get("type") or not row.get("details"):
        reasons.append("Current event-specific live data unavailable")
    source_ts = latest_source_timestamp(row.get("details"))
    if source_ts is None or not -2 <= now-source_ts <= 3:
        reasons.append("Event data has no fresh source timestamp")
    if effective_fee_coefficient(market, series, event) is None:
        reasons.append("Series taker fee is unknown")
    return reasons


def scalp_costs(book: dict[str, Any], side: str, qty: int, coefficient: float,
                *, target_move: float = .08, stop_move: float = .04,
                slippage: float = .01) -> dict[str, float] | None:
    ask, bid = number(book.get(side+"_ask")), number(book.get(side+"_bid"))
    if qty < 1 or not 0 < bid <= ask < 1:
        return None
    target, stop = min(.99, ask+target_move), max(.01, ask-stop_move)
    fee = estimated_taker_fee(qty, ask, coefficient)
    def net(exit_bid):
        return qty*(exit_bid-ask-slippage) - fee - estimated_taker_fee(qty,exit_bid,coefficient)
    return {"entry_ask": ask, "current_bid": bid, "quantity": qty,
            "target_bid": target, "stop_bid": stop,
            "entry_fee": fee, "target_net_usd": net(target),
            "stop_net_usd": net(stop), "timeout_net_usd": net(bid)}


def live_path_gate(book: dict[str, Any], features: dict[str, Any],
                   costs: dict[str, float] | None, side: str) -> list[str]:
    reasons = []
    if (book.get("quote_source") != "kalshi_ws_orderbook"
        or not book.get("book_consistent") or not book.get("market_stream_connected")
        or not 0 <= number(book.get("quote_event_age_ms")) <= 1000):
        reasons.append("Fresh sequence-checked book required")
    if costs is None or costs["target_net_usd"] <= 0:
        reasons.append("Target does not clear fees and slippage")
    if costs and costs["entry_ask"]-costs["current_bid"] > .02+1e-9:
        reasons.append("Spread exceeds two cents")
    if number(features.get(f"kalshi_{side}_60s_coverage"), 0) < 30:
        reasons.append("Thirty seconds of executable price history required")
    hi = number(features.get(f"kalshi_{side}_60s_bid_high"))
    lo = number(features.get(f"kalshi_{side}_60s_bid_low"))
    if not math.isfinite(hi) or not math.isfinite(lo) or hi-lo < .03:
        reasons.append("Recent contract bid movement is below three cents")
    if number(features.get(f"kalshi_{side}_15s_bid_change"), -1) < 0:
        reasons.append("Short-term bid is falling")
    return reasons
