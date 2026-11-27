"""Shadow labels and conservative calibration for Jev short-path forecasts.

Forecasts are recorded whether or not an order is placed. Labels come only from
sequence-checked executable book events received after the Jev answer. Missing
or disconnected paths are censored instead of being counted as losses or wins.
"""

from __future__ import annotations

import json
import math
import threading
import time
import base64
import zlib
from typing import Any, Callable

from .risk import estimated_taker_fee


class SwingForecasts:
    def __init__(self, connect: Callable, stream, fee_coeff: float, slippage: float):
        self.connect = connect
        self.stream = stream
        self.fee_coeff = fee_coeff
        self.slippage = slippage
        self._calibration_cache: dict[tuple, tuple[float, dict[str, float] | None]] = {}
        self._cache_lock = threading.Lock()

    @staticmethod
    def ensure_schema(con) -> None:
        con.execute("""CREATE TABLE IF NOT EXISTS swing_forecasts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            snapshot_id TEXT NOT NULL, ticker TEXT NOT NULL, asset TEXT NOT NULL,
            regime TEXT NOT NULL, side TEXT NOT NULL, policy_id TEXT NOT NULL,
            horizon_seconds REAL NOT NULL, input_ts REAL NOT NULL,
            response_ts REAL NOT NULL, deadline_ts REAL NOT NULL,
            quote_rx_ns INTEGER, book_sequence INTEGER, book_generation INTEGER,
            cf_source_ts REAL, entry_ask REAL NOT NULL, entry_bid REAL NOT NULL,
            target_bid REAL NOT NULL, stop_bid REAL NOT NULL,
            jev_target_p REAL NOT NULL, jev_stop_p REAL NOT NULL,
            jev_timeout_p REAL NOT NULL, actionable INTEGER NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending', outcome_ts REAL,
            outcome_bid REAL, shadow_net REAL, quote_path TEXT
        )""")
        con.execute("CREATE INDEX IF NOT EXISTS idx_swing_forecasts_pending ON swing_forecasts(status,deadline_ts)")
        con.execute("CREATE INDEX IF NOT EXISTS idx_swing_forecasts_calibration ON swing_forecasts(asset,regime,horizon_seconds,status,response_ts)")

    @staticmethod
    def _same_quote(a: dict[str, Any], b: dict[str, Any]) -> bool:
        return all(a.get(k) is not None and b.get(k) is not None
                   and abs(float(a[k]) - float(b[k])) < 1e-9
                   for k in ("yes_ask", "yes_bid", "no_ask", "no_bid"))

    @staticmethod
    def decode_path(value: str | None) -> list[dict[str, Any]]:
        if not value:
            return []
        if value.startswith("zlib64:"):
            return json.loads(zlib.decompress(base64.b64decode(value[7:])).decode())
        return json.loads(value)

    @staticmethod
    def _encode_path(path: list[dict[str, Any]]) -> str:
        raw = json.dumps(path, separators=(",", ":")).encode()
        return "zlib64:" + base64.b64encode(zlib.compress(raw, level=6)).decode()

    def record(self, analysis: dict[str, Any]) -> int:
        jev = analysis.get("jev") or {}
        policies = jev.get("_swing_policy_grid") or []
        probabilities = jev.get("swing_probabilities") or {}
        if not policies or not probabilities or self.stream is None:
            return 0
        ticker = str(analysis.get("ticker") or "")
        source_quote = jev.get("_quotes") or {}
        live_quote = self.stream.snapshot(ticker) or {}
        response_ts = time.time()
        actionable = int(bool(live_quote.get("market_stream_connected")
                              and live_quote.get("book_consistent")
                              and self._same_quote(source_quote, live_quote)
                              and live_quote.get("quote_event_age_ms") is not None
                              and 0 <= float(live_quote["quote_event_age_ms"]) <= 1000
                              and not jev.get("_quote_changed_after_response")))
        regime = str(jev.get("regime") or "unknown")
        close_ts = float(analysis.get("expiry_epoch") or response_ts + 60)
        outcomes = jev.get("swing_outcomes") or {}
        rows = []
        for policy in policies:
            policy_id = str(policy.get("id") or "")
            horizon = min(60.0, float(policy.get("horizon_seconds") or 0))
            if not policy_id or horizon <= 0:
                continue
            deadline = min(close_ts, response_ts + horizon)
            for side in ("yes", "no"):
                ask, bid = source_quote.get(f"{side}_ask"), source_quote.get(f"{side}_bid")
                raw_p = (probabilities.get(policy_id) or {}).get(side)
                if ask is None or bid is None or raw_p is None:
                    continue
                ask, bid = float(ask), float(bid)
                target = min(.99, ask + float(policy.get("target_move_probability_points") or 0))
                stop = max(.01, ask - float(policy.get("stop_move_probability_points") or 0))
                raw_p = min(1.0, max(0.0, float(raw_p)))
                choice = (outcomes.get(policy_id) or {}).get(side) or {}
                non_target = max(0.0, float(choice.get("stop") or 0)) + max(0.0, float(choice.get("timeout") or 0))
                stop_p = (1-raw_p) * float(choice.get("stop") or 0) / non_target if non_target else 1-raw_p
                timeout_p = max(0.0, 1-raw_p-stop_p)
                rows.append((
                    str(jev.get("_input_snapshot_id") or analysis.get("snapshot_id") or ""),
                    ticker, str(analysis.get("asset") or ""),
                    regime, side, policy_id, horizon, float(jev.get("_input_ts") or response_ts),
                    response_ts, deadline, source_quote.get("quote_rx_ns"),
                    source_quote.get("book_sequence"), source_quote.get("book_generation"),
                    jev.get("_input_cf_source_ts"), ask, bid, target, stop,
                    raw_p, stop_p, timeout_p, actionable,
                ))
        if not rows:
            return 0
        with self.connect() as con:
            con.executemany("""INSERT INTO swing_forecasts (
                snapshot_id,ticker,asset,regime,side,policy_id,horizon_seconds,
                input_ts,response_ts,deadline_ts,quote_rx_ns,book_sequence,
                book_generation,cf_source_ts,entry_ask,entry_bid,target_bid,stop_bid,
                jev_target_p,jev_stop_p,jev_timeout_p,actionable
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""", rows)
        return len(rows)

    def resolve(self, at_ts: float | None = None) -> int:
        now = time.time() if at_ts is None else float(at_ts)
        with self.connect() as con:
            pending = [dict(row) for row in con.execute(
                "SELECT * FROM swing_forecasts WHERE status='pending' ORDER BY response_ts LIMIT 1000"
            )]
        completed = []
        for row in pending:
            end = min(now, float(row["deadline_ts"]))
            path = self.stream.book_path(row["ticker"], float(row["response_ts"]), end)
            path_state = self.stream.book_path_state(row["ticker"])
            bid_key = f"{row['side']}_bid"
            status = None
            outcome_ts = None
            outcome_bid = None
            generation = row.get("book_generation")
            if (path_state.get("dropped_until") is not None
                    and float(path_state["dropped_until"]) >= float(row["response_ts"])):
                status = "censored"
            else:
                for point in path:
                    if generation is not None and point.get("generation") != generation:
                        status = "censored"
                        break
                    bid = point.get(bid_key)
                    if bid is None:
                        continue
                    if float(bid) >= float(row["target_bid"]):
                        status = "target"
                    elif float(bid) <= float(row["stop_bid"]):
                        status = "stop"
                    if status:
                        outcome_ts, outcome_bid = float(point["t"]), float(bid)
                        break
            if status is None and now >= float(row["deadline_ts"]):
                if (path and path[-1]["t"] >= float(row["deadline_ts"]) - 2.0
                        and path_state.get("connected")
                        and (generation is None or path_state.get("generation") == generation)):
                    status = "timeout"
                    outcome_ts, outcome_bid = float(row["deadline_ts"]), float(path[-1][bid_key])
                else:
                    status = "censored"
            if status is None:
                continue
            shadow_net = None
            if outcome_bid is not None:
                shadow_net = (
                    outcome_bid - float(row["entry_ask"])
                    - estimated_taker_fee(1, float(row["entry_ask"]), self.fee_coeff)
                    - estimated_taker_fee(1, outcome_bid, self.fee_coeff)
                    - self.slippage
                )
            completed.append((status, outcome_ts, outcome_bid, shadow_net,
                              self._encode_path(path), row["id"]))
        if completed:
            with self.connect() as con:
                con.executemany("""UPDATE swing_forecasts SET status=?,outcome_ts=?,outcome_bid=?,
                    shadow_net=?,quote_path=? WHERE id=? AND status='pending'""", completed)
            with self._cache_lock:
                self._calibration_cache.clear()
        return len(completed)

    def calibration(self, asset: str, regime: str, side: str, policy_id: str,
                    horizon: float, raw_target_p: float) -> dict[str, float] | None:
        """Use only similar, independently timed shadow paths from past answers."""
        cache_key = (asset, regime, side, policy_id, float(horizon), round(float(raw_target_p), 2))
        with self._cache_lock:
            cached = self._calibration_cache.get(cache_key)
            if cached and time.monotonic()-cached[0] < 5:
                return cached[1]
        with self.connect() as con:
            rows = con.execute("""SELECT ticker,response_ts,status,jev_target_p,outcome_bid FROM swing_forecasts
                WHERE actionable=1 AND asset=? AND regime=? AND side=? AND policy_id=? AND horizon_seconds=?
                AND status IN ('target','stop','timeout')
                AND ABS(jev_target_p-?)<=0.10 ORDER BY response_ts DESC LIMIT 1000""",
                (asset, regime, side, policy_id, float(horizon), float(raw_target_p))).fetchall()
        seen = set()
        labels = []
        timeout_bids = []
        for row in rows:
            # Repeated forecasts on the same book within ten seconds are not
            # independent trials and must not inflate confidence.
            bucket_key = (row["ticker"], int(float(row["response_ts"]) // 10))
            if bucket_key in seen:
                continue
            seen.add(bucket_key)
            labels.append(row["status"])
            if row["status"] == "timeout" and row["outcome_bid"] is not None:
                timeout_bids.append(float(row["outcome_bid"]))
        n = len(labels)
        if n < 30:
            with self._cache_lock:
                self._calibration_cache[cache_key] = (time.monotonic(), None)
            return None
        wins = labels.count("target")
        stops = labels.count("stop")
        # A weak Beta prior and a one-sided uncertainty deduction prevent a
        # noisy recent run of shadow wins from authorizing more aggressive bets.
        alpha, beta = wins + 2.0, n-wins + 2.0
        mean = alpha / (alpha + beta)
        sd = math.sqrt(alpha*beta / ((alpha+beta)**2 * (alpha+beta+1)))
        non_targets = n-wins
        stop_alpha, stop_beta = stops+2.0, non_targets-stops+2.0
        stop_mean = stop_alpha/(stop_alpha+stop_beta)
        stop_sd = math.sqrt(stop_alpha*stop_beta /
                            ((stop_alpha+stop_beta)**2*(stop_alpha+stop_beta+1)))
        result = {"n": float(n), "target_lower": max(0.0, mean - 1.28*sd),
                  "stop_share": min(1.0, stop_mean+1.28*stop_sd),
                  "observed_target": wins/n, "observed_stop": stops/n,
                  "observed_timeout": labels.count("timeout")/n}
        if len(timeout_bids) >= 10:
            timeout_bids.sort()
            result["timeout_bid_lower"] = timeout_bids[int(.1*(len(timeout_bids)-1))]
        with self._cache_lock:
            self._calibration_cache[cache_key] = (time.monotonic(), result)
        return result

    def summary(self) -> dict[str, Any]:
        with self.connect() as con:
            rows = con.execute("SELECT status,COUNT(*) FROM swing_forecasts GROUP BY status").fetchall()
        return {str(status): int(count) for status, count in rows}
