"""Market-wide Jev shadow router and forward executable-price labels.

No real-money order method is present. Domain coverage and positive forward net
performance must be demonstrated before an executor may use these signals.
"""
from __future__ import annotations

from collections import Counter
from datetime import UTC, datetime
import json
import math
from pathlib import Path
import sqlite3
import time
from typing import Any

from .jev import JevCrypto
from .engine import parse_time
from .config import SETTINGS
from .kalshi import Kalshi, KalshiAPIError
from .kalshi_market_stream import KalshiMarketStream
from .opportunities import number
from .universal import (Universe, compact_game_stats, compact_live_data, evidence_gate, effective_fee_coefficient,
                        latest_source_timestamp, live_path_gate, scalp_costs, series_ticker)


class ShadowLedger:
    def __init__(self, path: str | Path):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as con:
            con.execute("""CREATE TABLE IF NOT EXISTS signals (
                id INTEGER PRIMARY KEY, created_ts REAL NOT NULL, deadline_ts REAL NOT NULL,
                ticker TEXT NOT NULL, event_ticker TEXT, series TEXT NOT NULL, category TEXT NOT NULL,
                side TEXT NOT NULL, action TEXT NOT NULL, input_snapshot_ts REAL NOT NULL,
                source_ts REAL NOT NULL, book_generation INTEGER, entry_ask REAL NOT NULL,
                initial_bid REAL NOT NULL, target_bid REAL NOT NULL, stop_bid REAL NOT NULL,
                qty INTEGER NOT NULL, fee_coeff REAL NOT NULL, slippage REAL NOT NULL,
                target_p REAL NOT NULL, stop_p REAL NOT NULL, timeout_p REAL NOT NULL,
                estimated_ev REAL NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
                outcome_ts REAL, outcome_bid REAL, shadow_net REAL,
                initial_bid_size REAL, execution_verified INTEGER NOT NULL DEFAULT 0
            )""")
            existing = {r[1] for r in con.execute("PRAGMA table_info(signals)")}
            if "initial_bid_size" not in existing:
                con.execute("ALTER TABLE signals ADD COLUMN initial_bid_size REAL")
            if "execution_verified" not in existing:
                con.execute("ALTER TABLE signals ADD COLUMN execution_verified INTEGER NOT NULL DEFAULT 0")
            if "event_ticker" not in existing:
                con.execute("ALTER TABLE signals ADD COLUMN event_ticker TEXT")
            con.execute("UPDATE signals SET outcome_bid=NULL,shadow_net=NULL WHERE status='censored' AND shadow_net IS NOT NULL")
            con.execute("CREATE INDEX IF NOT EXISTS idx_universal_signals ON signals(status,deadline_ts)")
            con.execute("CREATE INDEX IF NOT EXISTS idx_universal_family ON signals(series,side,created_ts)")

    def connect(self):
        con = sqlite3.connect(self.path, timeout=5)
        con.row_factory = sqlite3.Row
        return con

    def record(self, signal: dict[str, Any]) -> int:
        columns = tuple(signal)
        with self.connect() as con:
            cur = con.execute(f"INSERT INTO signals ({','.join(columns)}) VALUES ({','.join('?' for _ in columns)})",
                              tuple(signal.values()))
            return int(cur.lastrowid)

    def pending_tickers(self) -> set[str]:
        with self.connect() as con:
            return {str(r[0]) for r in con.execute(
                "SELECT DISTINCT ticker FROM signals WHERE status='pending'")}

    def censor_pending(self) -> int:
        """A process restart loses the sequence-continuous book path."""
        with self.connect() as con:
            cur = con.execute("UPDATE signals SET status='censored' WHERE status='pending'")
            return int(cur.rowcount)

    def resolve(self, stream, now: float | None = None) -> int:
        now = time.time() if now is None else now
        with self.connect() as con:
            pending = [dict(r) for r in con.execute(
                "SELECT * FROM signals WHERE status='pending' ORDER BY created_ts LIMIT 500")]
        finished = []
        for row in pending:
            end = min(now, row["deadline_ts"])
            path = stream.book_path(row["ticker"], row["created_ts"], end)
            state = stream.book_path_state(row["ticker"])
            outcome = bid = at = None
            if state.get("dropped_until") is not None and state["dropped_until"] >= row["created_ts"]:
                outcome = "censored"
            else:
                for point in path:
                    if row["book_generation"] is not None and point.get("generation") != row["book_generation"]:
                        outcome = "censored"
                        break
                    value = point.get(row["side"]+"_bid")
                    if value is None:
                        continue
                    size = number(point.get(row["side"]+"_bid_size"), 0)
                    if value >= row["target_bid"]:
                        # A price print without enough displayed bid depth is
                        # not an executable exit for the modeled quantity.
                        if size >= row["qty"]:
                            outcome = "target"
                    elif value <= row["stop_bid"]:
                        outcome = "stop" if size >= row["qty"] else "censored"
                    if outcome:
                        if outcome != "censored":
                            bid, at = float(value), float(point["t"])
                        break
            if outcome is None and now >= row["deadline_ts"]:
                if state.get("connected") and state.get("generation") == row["book_generation"]:
                    # A sequence-checked, continuously connected book with no
                    # later delta keeps the initial bid valid at timeout.
                    latest = path[-1].get(row["side"]+"_bid") if path else row["initial_bid"]
                    size = (path[-1].get(row["side"]+"_bid_size") if path
                            else row["initial_bid_size"])
                    if latest is not None and number(size, 0) >= row["qty"]:
                        outcome, bid, at = "timeout", float(latest), row["deadline_ts"]
                if outcome is None:
                    outcome = "censored"
            if outcome is None:
                continue
            net = None
            if bid is not None:
                from .risk import estimated_taker_fee
                qty = int(row["qty"])
                net = (qty*(bid-row["entry_ask"]-row["slippage"])
                       -estimated_taker_fee(qty,row["entry_ask"],row["fee_coeff"])
                       -estimated_taker_fee(qty,bid,row["fee_coeff"]))
            finished.append((outcome, at, bid, net, row["id"]))
        if finished:
            with self.connect() as con:
                con.executemany("UPDATE signals SET status=?,outcome_ts=?,outcome_bid=?,shadow_net=? WHERE id=? AND status='pending'", finished)
        return len(finished)

    def promotion(self, series: str, side: str) -> dict[str, Any]:
        """Conservative gate over independent forward labels, never model confidence."""
        with self.connect() as con:
            rows = [dict(r) for r in con.execute("""SELECT ticker,event_ticker,created_ts,shadow_net FROM signals
                WHERE series=? AND side=? AND action=? AND status IN ('target','stop','timeout')
                AND execution_verified=1 AND shadow_net IS NOT NULL ORDER BY created_ts""", (series,side,"buy_"+side))]
            censored = con.execute("""SELECT COUNT(*) FROM signals WHERE series=? AND side=?
                AND action=? AND status='censored' AND execution_verified=1""",(series,side,"buy_"+side)).fetchone()[0]
        independent = []
        last_by_event = {}
        for row in rows:
            event_key = row["event_ticker"] or row["ticker"]
            if row["created_ts"]-last_by_event.get(event_key, -1e100) < 60:
                continue
            independent.append(row)
            last_by_event[event_key] = row["created_ts"]
        reasons = []
        if len(independent) < 100:
            reasons.append(f"Only {len(independent)}/100 independent labeled signals")
        if censored and censored/max(1,censored+len(rows)) > .05:
            reasons.append("More than 5% of selected forward paths were censored")
        if independent:
            values = [float(r["shadow_net"]) for r in independent]
            split = max(1, int(len(values)*.8))
            validation = values[split:]
            def lower(xs):
                if len(xs) < 2:
                    return float("-inf")
                mean = sum(xs)/len(xs)
                sd = math.sqrt(sum((x-mean)**2 for x in xs)/(len(xs)-1))
                return mean-1.96*sd/math.sqrt(len(xs))
            if lower(values) <= 0:
                reasons.append("Full forward net lower bound is not positive")
            if lower(validation) <= 0:
                reasons.append("Later out-of-sample net lower bound is not positive")
            counts = Counter(r["event_ticker"] or r["ticker"] for r in independent)
            if max(counts.values()) > max(20, .2*len(independent)):
                reasons.append("One event dominates the evidence")
            equity = peak = drawdown = 0.0
            for value in values:
                equity += value
                peak = max(peak,equity)
                drawdown = max(drawdown,peak-equity)
            if drawdown > 1:
                reasons.append("Observed shadow drawdown exceeds $1")
        return {"eligible": not reasons, "independent_samples": len(independent),
                "censored":int(censored),
                "reasons": reasons}

    def summary(self):
        with self.connect() as con:
            counts = {r["status"]:r["n"] for r in con.execute(
                "SELECT status,COUNT(*) AS n FROM signals GROUP BY status")}
            verified_counts = {r["status"]:r["n"] for r in con.execute(
                "SELECT status,COUNT(*) AS n FROM signals WHERE execution_verified=1 GROUP BY status")}
            selected = con.execute("""SELECT COUNT(*),COALESCE(SUM(shadow_net),0)
                FROM signals WHERE execution_verified=1 AND action IN ('buy_yes','buy_no')
                AND status IN ('target','stop','timeout')""").fetchone()
            baseline = con.execute("""SELECT COUNT(*),COALESCE(SUM(shadow_net),0)
                FROM signals WHERE execution_verified=1 AND action='baseline'
                AND status IN ('target','stop','timeout')""").fetchone()
            recent = [dict(r) for r in con.execute("""SELECT ticker,series,category,side,action,
                estimated_ev,status,shadow_net,created_ts FROM signals ORDER BY id DESC LIMIT 20""")]
        return {"counts": counts, "verified_counts": verified_counts,
                "selected_buy_labels":int(selected[0]),"selected_buy_net_usd":round(float(selected[1]),4),
                "baseline_labels":int(baseline[0]),"baseline_net_usd":round(float(baseline[1]),4),
                "recent": recent}


class SharedJevBudget:
    """Reserve scout calls in the live bot's SQLite budget before paid I/O."""

    def __init__(self, path: str | Path | None = None):
        selected = Path(path or SETTINGS.db_path)
        if not selected.is_absolute():
            selected = Path(__file__).resolve().parent.parent / selected
        self.path = selected

    def connect(self):
        return sqlite3.connect(self.path, timeout=15)

    def reserve(self, ticker: str, *, allow_when_price_only: bool = False) -> int | None:
        if not self.path.is_file():
            return None
        now = time.time()
        reserve = 32768 / 1_000_000 * SETTINGS.jev_est_cost_per_million_input
        try:
            with self.connect() as con:
                con.execute("BEGIN IMMEDIATE")
                runtime = dict(con.execute("SELECT key,value FROM runtime_settings"))
                if runtime.get("profit_mode") == "price_only" and not allow_when_price_only:
                    return None
                controls = con.execute("SELECT value FROM state WHERE key='cost_controls_started_ts'").fetchone()
                start = max(now-86400,float(controls[0]) if controls else now)
                hour = con.execute("SELECT COUNT(*) FROM jev_calls WHERE ts>=?",(now-3600,)).fetchone()[0]
                day = datetime.now(UTC).replace(hour=0,minute=0,second=0,microsecond=0).timestamp()
                day_count = con.execute("SELECT COUNT(*) FROM jev_calls WHERE ts>=?",(day,)).fetchone()[0]
                cost = con.execute("SELECT COALESCE(SUM(estimated_cost_usd),0) FROM jev_calls WHERE ts>=?",(start,)).fetchone()[0]
                last = con.execute("SELECT MAX(ts) FROM jev_calls").fetchone()[0]
                market_last = con.execute("SELECT MAX(ts) FROM jev_calls WHERE ticker=?",(ticker,)).fetchone()[0]
                max_hour = int(runtime.get("jev_max_calls_hour","0"))
                max_day = int(runtime.get("jev_max_calls_day","0"))
                max_cost = float(runtime.get("jev_max_cost_day",str(SETTINGS.jev_max_cost_day)))
                call_spacing = float(runtime.get("jev_min_call_interval_seconds","0"))
                market_spacing = float(runtime.get("jev_min_market_interval_seconds","0"))
                if (max_hour > 0 and hour >= max_hour
                    or max_day > 0 and day_count >= max_day
                    or max_cost > 0 and cost+reserve > max_cost
                    or last is not None and now-last < call_spacing
                    or market_last is not None and now-market_last < market_spacing):
                    return None
                cur = con.execute("""INSERT INTO jev_calls(ts,ticker,estimated_cost_usd,cost_source)
                    VALUES(?,?,?,'reserved_or_unconfirmed')""",(now,ticker,reserve))
                return int(cur.lastrowid)
        except (sqlite3.Error,ValueError,TypeError):
            return None

    def settle(self, token: int, usage: dict[str, Any]) -> None:
        tokens = 0
        for name in ("input_tokens","prompt_tokens","tokens"):
            try:
                if usage.get(name) is not None:
                    tokens = max(0,int(usage[name]))
                    break
            except (ValueError,TypeError):
                pass
        try:
            provider_cost = float(usage.get("cost"))
        except (ValueError,TypeError):
            provider_cost = float("nan")
        if math.isfinite(provider_cost) and provider_cost >= 0:
            cost, source = provider_cost, "provider"
        elif tokens:
            cost, source = tokens/1_000_000*SETTINGS.jev_est_cost_per_million_input, "token_estimate"
        else:
            return  # Failed/unknown calls retain the conservative reservation.
        with self.connect() as con:
            con.execute("UPDATE jev_calls SET input_tokens=?,estimated_cost_usd=?,cost_source=? WHERE id=?",
                        (tokens,cost,source,token))


class UniversalJev:
    """Jev sees one event and its complete available evidence, with strict output."""
    def __init__(self, client: JevCrypto):
        self.client = client

    def evaluate(self, state: dict[str, Any]) -> dict[str, Any]:
        questions = {
            "action": {"type":"choice", "instructions": (
                "Choose BUY YES, BUY NO or WAIT for a short-horizon executable bid move. "
                "Read the exact settlement rules and current event state. Consider both target-first, "
                "stop-first and timeout outcomes, spread, both trading fees, depth, adverse selection, "
                "and whether the event data is complete. Never assume a low ask must rebound. "
                "WAIT if either side lacks evidence or its expected executable net is not convincingly positive."),
                "criteria":{"buy_yes":"YES has a well-supported net-positive target-before-stop path",
                            "buy_no":"NO has a well-supported net-positive target-before-stop path",
                            "wait":"Neither path is reliably positive"}},
            "yes_path": {"type":"choice", "instructions": (
                "For the proposed YES entry and exactly the supplied horizon, classify whether the "
                "executable YES bid first reaches the target, first reaches the stop, or reaches neither. "
                "A spread crossing does not imply a fill; account for event-state changes."),
                "criteria":{"target_first":"Target first", "stop_first":"Stop first",
                            "timeout":"Neither barrier before the horizon"}},
            "no_path": {"type":"choice", "instructions": (
                "For the proposed NO entry and exactly the supplied horizon, classify whether the "
                "executable NO bid first reaches the target, first reaches the stop, or reaches neither."),
                "criteria":{"target_first":"Target first", "stop_first":"Stop first",
                            "timeout":"Neither barrier before the horizon"}},
            "data_quality":{"type":"score", "instructions":"Rate event-data relevance, freshness and completeness; low if key causes are missing.",
                            "criteria":["Unusable","Weak","Mixed","Good","Excellent"]},
            "adverse_risk":{"type":"score", "instructions":"Rate risk of a jump, halt, early close or adverse selection within the horizon.",
                            "criteria":["Low","Below average","Normal","Elevated","Extreme"]},
        }
        data = self.client._post({"model": self.client.settings.jev_model,
                                  "state": state, "questions": questions}).json()
        answers = data.get("answers") or {}
        action = (answers.get("action") or {}).get("choice")
        if action not in questions["action"]["criteria"]:
            raise ValueError("Jev action missing or invalid")
        distributions = {}
        for side in ("yes","no"):
            raw = (answers.get(side+"_path") or {}).get("probabilities") or {}
            try:
                values = {k:float(raw[k]) for k in ("target_first","stop_first","timeout")}
            except (KeyError,ValueError,TypeError) as exc:
                raise ValueError(f"Jev {side} path incomplete") from exc
            if any(not math.isfinite(v) or not 0 <= v <= 1 for v in values.values()) or abs(sum(values.values())-1) > .01:
                raise ValueError(f"Jev {side} path probabilities invalid")
            distributions[side] = values
        for name in ("data_quality","adverse_risk"):
            score = number((answers.get(name) or {}).get("score"))
            if not math.isfinite(score) or not 0 <= score <= 4:
                raise ValueError(f"Jev {name} missing or invalid")
        return {"action":action,"paths":distributions,
                "data_quality":float(answers["data_quality"]["score"]),
                "adverse_risk":float(answers["adverse_risk"]["score"]),
                "usage":data.get("usage") or {}}


class UniversalShadow:
    def __init__(self, *, kalshi: Kalshi | None = None, stream: KalshiMarketStream | None = None,
                 ledger: ShadowLedger | None = None, jev: UniversalJev | None = None,
                 budget: SharedJevBudget | None = None, max_model_calls_hour: int = 6,
                 allow_price_only_shadow_jev: bool = False):
        self.k = kalshi or Kalshi()
        self.stream = stream or KalshiMarketStream(self.k)
        self.universe = Universe(self.k)
        self.ledger = ledger or ShadowLedger("data/universal_shadow.sqlite3")
        self.ledger.censor_pending()
        self.jev = jev or UniversalJev(JevCrypto())
        self.budget = budget or SharedJevBudget()
        self.max_model_calls_hour = max_model_calls_hour
        self.allow_price_only_shadow_jev = allow_price_only_shadow_jev
        self._series_cache: dict[str, dict[str, Any]] = {}
        self._event_cache: dict[str, dict[str, Any]] = {}
        self._last_model: dict[str, float] = {}
        self._model_calls: list[float] = []
        self._last_baseline: dict[tuple[str, str], float] = {}
        self._missing_live_data_until: dict[str, float] = {}
        self._milestone_cache: dict[str, tuple[float, dict[str, Any] | None]] = {}
        self._last_subscription_ts = 0.0
        self._subscribed: set[str] = set()
        self.last_diagnostics: list[dict[str, Any]] = []

    def _series(self, series: str) -> dict[str, Any]:
        if series not in self._series_cache:
            self._series_cache[series] = self.k.get_series(series)
        return self._series_cache[series]

    def _event(self, ticker: str) -> dict[str, Any]:
        if ticker not in self._event_cache:
            self._event_cache[ticker] = self.k.get_event(ticker,with_nested=False)
        return self._event_cache[ticker]

    def _sports_live_data(self, ticker: str, event: dict[str, Any]) -> tuple[dict[str, Any] | None, str]:
        scope = (event.get("product_metadata") or {}).get("competition_scope")
        if scope not in {"Game", "Spread", "Point Total"}:
            return None, "Game stats do not cover this contract's outcome"
        cached = self._milestone_cache.get(ticker)
        if cached is None or time.time() >= cached[0]:
            matches = [m for m in self.k.milestones_for_event(ticker)
                       if m.get("category") == "Sports"
                       and ticker in (m.get("related_event_tickers") or [])
                       and m.get("type") in {"football_game", "basketball_game", "baseball_game",
                                                 "hockey_match", "soccer_match"}]
            milestone = matches[0] if len(matches) == 1 else None
            self._milestone_cache[ticker] = (time.time()+900,milestone)
        else:
            milestone = cached[1]
        if not milestone:
            return None, "No unique supported game milestone"
        start = parse_time(milestone.get("start_date"))
        if start is None or time.time() < start:
            return None, "Game has not started"
        data = compact_game_stats(self.k.game_stats(str(milestone["id"])), milestone)
        if data is None:
            return None, "No timestamped game score updates"
        return {"live_data":data}, ""

    def refresh_subscriptions(self):
        if (not self._subscribed and len(self.universe.candidates) < 16
                and self.universe.pages.get("standard",0) < 8):
            # A first-page handful would otherwise lock the stream to only a
            # few markets for its initial sixty-second observation window.
            return
        if self._subscribed and time.time()-self._last_subscription_ts < 60:
            return
        # The stream reconnects for any set change, so even a retained ticker
        # would lose sequence continuity. Finish every pending label first.
        if self.ledger.pending_tickers():
            return
        wanted: set[str] = set()
        for row in self.universe.watchlist():
            if len(wanted) >= 64:
                break
            wanted.add(str(row["ticker"]))
        if wanted != self._subscribed:
            self.stream.set_markets(wanted)
            self.stream.start()
            self._subscribed = wanted
        self._last_subscription_ts = time.time()

    def _hourly_calls(self) -> int:
        cutoff = time.time()-3600
        self._model_calls = [t for t in self._model_calls if t >= cutoff]
        return len(self._model_calls)

    def tick(self, *, call_jev: bool = False) -> dict[str, Any]:
        self.universe.scan()
        self.refresh_subscriptions()
        self.ledger.resolve(self.stream)
        diagnostics = []
        ranked = []
        observed = sorted((self.universe.candidates[t] for t in self._subscribed
                           if t in self.universe.candidates),
                          key=lambda m:-float(m["_watch_score"]))
        for market in observed:
            ticker = str(market["ticker"])
            book = self.stream.snapshot(ticker) or {}
            # Reject stale/empty books before spending API reads on metadata.
            if (book.get("quote_source") != "kalshi_ws_orderbook"
                or not book.get("book_consistent") or not book.get("market_stream_connected")
                or not 0 <= number(book.get("quote_event_age_ms")) <= 1000):
                diagnostics.append({"ticker":ticker,"blockers":["Fresh book and 30 seconds of live price history required"]})
                continue
            features = self.stream.quote_features(ticker)
            if max(number(features.get("kalshi_yes_60s_coverage"),0),
                   number(features.get("kalshi_no_60s_coverage"),0)) < 30:
                diagnostics.append({"ticker":ticker,"blockers":["Fresh book and 30 seconds of live price history required"]})
                continue
            # Standard-fee math is used only to rank expensive metadata reads.
            # The actual fee must be verified before a model call or label.
            sides = {}
            for side in ("yes","no"):
                ask = number(book.get(side+"_ask"))
                depth = min(number(book.get(side+"_ask_size"),0),number(book.get(side+"_bid_size"),0))
                qty = 0 if not math.isfinite(ask) or not math.isfinite(depth) else min(10,int(depth),int(5/max(ask,.01)))
                costs = scalp_costs(book,side,qty,.07)
                reasons = live_path_gate(book,features,costs,side)
                sides[side] = {"costs":costs,"blockers":reasons}
            if all(sides[s]["blockers"] for s in sides):
                diagnostics.append({"ticker":ticker,"blockers":list(dict.fromkeys(
                    sides["yes"]["blockers"]+sides["no"]["blockers"]))})
                continue
            score = max((sides[s]["costs"] or {}).get("target_net_usd",0)
                        for s in sides if not sides[s]["blockers"])
            ranked.append((score,market,book,features))
        ranked.sort(key=lambda item:-item[0])
        eligible_events = 0
        # Try each known series first so a busy sports family without a live
        # event feed cannot consume the whole metadata budget every pass.
        selected = []
        selected_series = set()
        for item in ranked:
            family = series_ticker(item[1])
            if family not in selected_series:
                selected.append(item)
                selected_series.add(family)
            if len(selected) >= 6:
                break
        for score,market,book,features in selected:
            ticker = str(market["ticker"])
            try:
                series = self._series(series_ticker(market))
                event = self._event(str(market["event_ticker"]))
                fee = effective_fee_coefficient(market, series, event)
                if fee is None:
                    diagnostics.append({"ticker":ticker,"blockers":["Market-specific taker fee unknown"]})
                    continue
                sides = {}
                for side in ("yes","no"):
                    ask = number(book.get(side+"_ask"))
                    depth = min(number(book.get(side+"_ask_size"),0),number(book.get(side+"_bid_size"),0))
                    qty = 0 if not math.isfinite(ask) or not math.isfinite(depth) else min(10,int(depth),int(5/max(ask,.01)))
                    costs = scalp_costs(book,side,qty,fee)
                    sides[side] = {"costs":costs,"blockers":live_path_gate(book,features,costs,side)}
                if all(sides[s]["blockers"] for s in sides):
                    diagnostics.append({"ticker":ticker,"blockers":list(dict.fromkeys(
                        sides["yes"]["blockers"]+sides["no"]["blockers"]))})
                    continue
                # Learn the executable path even when no domain feed exists.
                # Baselines can never pass the Jev promotion gate.
                for side in ("yes","no"):
                    costs = sides[side]["costs"]
                    if sides[side]["blockers"] or not costs:
                        continue
                    now = time.time()
                    key = (ticker,side)
                    if now-self._last_baseline.get(key,0) < 60 or now-self._last_subscription_ts >= 55:
                        continue
                    self.ledger.record({"created_ts":now,"deadline_ts":min(now+60,
                        float(parse_time(market.get("close_time")) or now+60)),
                        "ticker":ticker,"event_ticker":market.get("event_ticker"),"series":series_ticker(market),
                        "category":str(series.get("category") or "unknown"),"side":side,
                        "action":"baseline","input_snapshot_ts":now,"source_ts":0,
                        "book_generation":book.get("book_generation"),
                        "entry_ask":costs["entry_ask"],"initial_bid":costs["current_bid"],
                        "initial_bid_size":number(book.get(side+"_bid_size"),0),
                        "execution_verified":1,
                        "target_bid":costs["target_bid"],"stop_bid":costs["stop_bid"],
                        "qty":costs["quantity"],"fee_coeff":fee,"slippage":.01,
                        "target_p":0,"stop_p":0,"timeout_p":1,"estimated_ev":0})
                    self._last_baseline[key] = now
                event_ticker = str(market["event_ticker"])
                live_data: dict[str, Any] | None = None
                if time.time() >= self._missing_live_data_until.get(event_ticker, 0):
                    try:
                        live_data = self.k.event_live_data(event_ticker,"15min")
                    except KalshiAPIError as exc:
                        if exc.status_code != 404:
                            raise
                        self._missing_live_data_until[event_ticker] = time.time()+1800
                if live_data is None and series.get("category") == "Sports":
                    live_data, reason = self._sports_live_data(event_ticker, event)
                    if live_data is None:
                        diagnostics.append({"ticker":ticker,"blockers":[reason]})
                        continue
                if live_data is None:
                    diagnostics.append({"ticker":ticker,"blockers":["No supported event live data"]})
                    continue
                blockers = evidence_gate(market,series,live_data,event=event)
                if blockers:
                    diagnostics.append({"ticker":ticker,"blockers":blockers})
                    continue
                eligible_events += 1
                if not call_jev:
                    diagnostics.append({"ticker":ticker,"blockers":["Jev calls disabled for this read-only tick"]})
                    continue
                if self._hourly_calls() >= self.max_model_calls_hour or time.time()-self._last_model.get(ticker,0)<60:
                    diagnostics.append({"ticker":ticker,"blockers":["Jev pacing or hourly cap"]})
                    continue
                state = {"market":{k:market.get(k) for k in (
                    "ticker","event_ticker","title","yes_sub_title","no_sub_title","close_time",
                    "rules_primary","rules_secondary","strike_type","floor_strike","cap_strike")},
                    "series":{k:series.get(k) for k in ("ticker","category","settlement_sources","fee_type","fee_multiplier")},
                    "event":{k:event.get(k) for k in ("title","category","product_metadata","fee_type_override","fee_multiplier_override")},
                    "event_live_data":compact_live_data(live_data.get("live_data")),
                    "book":book,"quote_features":features,
                    "recent_contract_trades":self.stream.trade_metrics(ticker),
                    "economics_by_side":sides,
                    "horizon_seconds":60,
                    "limitations":["Only Kalshi event live data is connected for this category",
                                   "Model confidence is not empirical trading accuracy",
                                   "No order is submitted; outcome will be labeled from future executable bids"]}
                token = self.budget.reserve(ticker, allow_when_price_only=self.allow_price_only_shadow_jev)
                if token is None:
                    diagnostics.append({"ticker":ticker,"blockers":["Shared Jev cost or call budget unavailable"]})
                    continue
                input_ts=time.time()
                self._model_calls.append(input_ts)
                self._last_model[ticker]=input_ts
                decision=self.jev.evaluate(state)
                self.budget.settle(token,decision.get("usage") or {})
                # Any post-call book change makes the original proposal stale.
                current=self.stream.snapshot(ticker) or {}
                if (not current.get("book_consistent") or current.get("book_generation") != book.get("book_generation")
                    or not 0 <= number(current.get("quote_event_age_ms")) <= 1000
                    or evidence_gate(market,series,live_data,event=event)
                    or any(current.get(k)!=book.get(k) for k in ("yes_ask","yes_bid","no_ask","no_bid"))):
                    diagnostics.append({"ticker":ticker,"blockers":["Executable book or source data stale after Jev call"]})
                    continue
                for side in ("yes","no"):
                    proposal=sides[side]
                    costs=proposal["costs"]
                    if proposal["blockers"] or not costs:
                        continue
                    p=decision["paths"][side]
                    ev=(p["target_first"]*costs["target_net_usd"]
                        +p["stop_first"]*costs["stop_net_usd"]
                        +p["timeout"]*costs["timeout_net_usd"])
                    action=decision["action"] if decision["action"] == "buy_"+side else "wait"
                    if decision["data_quality"]<3 or decision["adverse_risk"]>=3 or ev<=0:
                        action="wait"
                    self.ledger.record({"created_ts":time.time(),"deadline_ts":min(time.time()+60,
                        float(parse_time(market.get("close_time")) or time.time()+60)),
                        "ticker":ticker,"event_ticker":market.get("event_ticker"),
                        "series":series_ticker(market),"category":str(series.get("category") or "unknown"),
                        "side":side,"action":action,"input_snapshot_ts":input_ts,
                        "source_ts":latest_source_timestamp((live_data.get("live_data") or {}).get("details")) or input_ts,
                        "book_generation":book.get("book_generation"),
                        "entry_ask":costs["entry_ask"],"initial_bid":costs["current_bid"],
                        "initial_bid_size":number(book.get(side+"_bid_size"),0),
                        "execution_verified":1,
                        "target_bid":costs["target_bid"],"stop_bid":costs["stop_bid"],
                        "qty":costs["quantity"],"fee_coeff":fee,"slippage":.01,
                        "target_p":p["target_first"],"stop_p":p["stop_first"],"timeout_p":p["timeout"],
                        "estimated_ev":ev})
                    diagnostics.append({"ticker":ticker,"side":side,"action":action,
                                        "estimated_ev":round(ev,4),"promotion":self.ledger.promotion(series_ticker(market),side)})
            except Exception as exc:
                diagnostics.append({"ticker":ticker,"blockers":[f"Evidence or Jev check failed: {exc}"]})
            if eligible_events >= 2:
                break
        self.last_diagnostics=diagnostics[-100:]
        return self.status()

    def status(self):
        return {"mode":"shadow","universe":self.universe.status(),
                "subscriptions":len(self._subscribed),
                "stream":self.stream.stats(),"ledger":self.ledger.summary(),
                "diagnostics":self.last_diagnostics,
                "jev_calls_hour":self._hourly_calls()}
