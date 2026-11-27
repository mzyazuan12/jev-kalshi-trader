import sqlite3
import time
from types import SimpleNamespace
from dataclasses import replace
from unittest.mock import patch

import pytest

from crypto_edge.autobot import CryptoAutoTrader
from crypto_edge.kalshi_market_stream import KalshiMarketStream
from crypto_edge.kalshi import Kalshi
from crypto_edge.config import SETTINGS
from crypto_edge.swing_forecasts import SwingForecasts
from test_active_candidates import make_bot
from test_net_profit import ModelEngine


def _book(stream, seq, yes_bid, no_bid):
    stream._handle({"type": "orderbook_snapshot", "sid": 1, "seq": seq,
                    "msg": {"market_ticker": "TEST",
                            "yes_dollars_fp": [[str(yes_bid), "10"]],
                            "no_dollars_fp": [[str(no_bid), "10"]]}})


def test_book_changes_wake_exits_and_queue_fast_analysis(tmp_path):
    bot = make_bot(tmp_path)
    bot.update_runtime({"profit_mode": "fast_swing"}, "APPLY LIVE SETTINGS")
    stream = KalshiMarketStream(SimpleNamespace())
    bot.engine.market_stream = stream
    stream.set_update_callback(bot._on_market_update)
    stream._connected = True
    stream._subscribed = {"TEST"}
    bot.running = bot.entries_enabled = True
    _book(stream, 1, .48, .50)
    assert "TEST" in bot._pending_tickers
    bot._pending_tickers.clear()
    bot._exit_wakeup.clear()
    _book(stream, 2, .49, .50)
    assert bot._exit_wakeup.is_set()
    assert len(stream.book_path("TEST", 0, time.time()+1)) == 2


def test_wait_requires_a_material_new_book_move_but_buy_reacts_to_one_tick(tmp_path):
    bot = make_bot(tmp_path)
    bot.update_runtime({"profit_mode": "fast_swing"}, "APPLY LIVE SETTINGS")
    stream = KalshiMarketStream(SimpleNamespace())
    bot.engine.market_stream = stream
    stream.set_update_callback(bot._on_market_update)
    stream._connected = True
    stream._subscribed = {"TEST"}
    bot.running = bot.entries_enabled = True
    bot.latest_analyses = {"TEST": {"jev": {"scalp_action": "wait"}}}
    _book(stream, 1, .46, .50)
    bot._pending_tickers.clear()
    _book(stream, 2, .47, .50)
    assert "TEST" not in bot._pending_tickers
    bot._last_signal_ts["TEST"] = 0
    _book(stream, 3, .48, .50)
    assert "TEST" in bot._pending_tickers
    bot._pending_tickers.clear()
    bot._last_signal_ts["TEST"] = 0
    bot.latest_analyses["TEST"]["jev"]["scalp_action"] = "buy_yes"
    _book(stream, 4, .49, .50)
    assert "TEST" in bot._pending_tickers


def test_negative_wait_ignores_depth_churn_and_needs_a_larger_reprice(tmp_path):
    bot = make_bot(tmp_path)
    bot.update_runtime({"profit_mode": "fast_swing"}, "APPLY LIVE SETTINGS")
    snap = {"book_consistent": True, "yes_bid": .40, "yes_ask": .41,
            "no_bid": .59, "no_ask": .60, "yes_bid_size": 20, "yes_ask_size": 20}
    bot.engine.market_stream = SimpleNamespace(snapshot=lambda ticker: snap)
    bot.running = bot.entries_enabled = True
    bot.latest_analyses = {"TEST": {"jev": {"scalp_action": "wait"},
                                    "eligibility": {"diagnostics": [{"swing_ev": -.04}]}}}
    bot._on_market_update("TEST")
    bot._pending_tickers.clear()
    bot._last_signal_ts["TEST"] = 0
    snap["yes_bid_size"] = 100
    bot._on_market_update("TEST")
    assert "TEST" not in bot._pending_tickers
    snap["yes_bid"] = .45
    snap["yes_ask"] = .46
    bot._on_market_update("TEST")
    assert "TEST" not in bot._pending_tickers
    snap["yes_bid"] = .46
    snap["yes_ask"] = .47
    bot._on_market_update("TEST")
    assert "TEST" in bot._pending_tickers


def test_negative_wait_needs_larger_cf_move_than_buy(tmp_path):
    bot = make_bot(tmp_path)
    bot.update_runtime({"profit_mode": "fast_swing"}, "APPLY LIVE SETTINGS")
    bot.running = bot.entries_enabled = True
    bot.tracked_markets = [{"asset": "BTC", "ticker": "TEST"}]
    bot.latest_analyses = {"TEST": {"jev": {"scalp_action": "wait"},
                                    "eligibility": {"diagnostics": [{"swing_ev": -.04}]}}}
    bot._last_cf_signal["BTC"] = 100
    bot._on_reference_update("BTC", 100.05)
    assert "TEST" not in bot._pending_tickers
    bot._on_reference_update("BTC", 100.11)
    assert "TEST" in bot._pending_tickers
    bot._pending_tickers.clear()
    bot._last_cf_signal["BTC"] = 100
    bot._last_signal_ts["cf:BTC"] = 0
    bot.latest_analyses["TEST"]["jev"]["scalp_action"] = "buy_yes"
    bot._on_reference_update("BTC", 100.03)
    assert "TEST" in bot._pending_tickers


def test_fast_discovery_does_not_rebuy_same_paid_snapshot(tmp_path):
    bot = make_bot(tmp_path)
    bot.update_runtime({"profit_mode": "fast_swing"}, "APPLY LIVE SETTINGS")
    bot.running = bot.entries_enabled = True
    discovered = ["A"]
    bot._discover_markets = lambda: setattr(bot, "tracked_markets", [
        {"ticker": ticker} for ticker in discovered])
    modeled = []
    bot._refresh_candidates_and_maybe_enter = lambda **kwargs: modeled.append(kwargs.get("selected_tickers"))
    bot.next_discovery_ts = 0
    bot._scan_cycle()
    assert modeled == [None]
    assert bot.next_candidate_ts == float("inf")
    bot.next_discovery_ts = 0
    bot._scan_cycle()
    assert modeled == [None]
    discovered.append("B")
    bot.next_discovery_ts = 0
    bot._scan_cycle()
    assert modeled[-1] == ["B"]
    with bot._signal_lock:
        bot._pending_tickers["A"] = time.monotonic()
    bot._scan_cycle()
    assert modeled[-1] == ["A"]


def test_fast_mode_screens_unaffordable_books_even_with_economy_off(tmp_path):
    bot = make_bot(tmp_path)
    bot.update_runtime({"profit_mode": "fast_swing", "jev_economy_mode": False},
                       "APPLY LIVE SETTINGS")
    bot.engine = ModelEngine()
    bot._entry_budget = lambda: 0
    result = bot._analysis_with_cache("TEST")
    assert "No capacity" in result["model_deferred"]
    assert bot.engine.calls == []


def test_kalshi_local_governor_allows_short_burst_per_shard():
    kalshi = Kalshi(replace(SETTINGS, kalshi_write_rps=2))
    with patch("crypto_edge.kalshi.time.monotonic", return_value=10), \
         patch("crypto_edge.kalshi.time.sleep") as sleep:
        kalshi._throttle("write:2")
        kalshi._throttle("write:2")
        kalshi._throttle("write:3")
        sleep.assert_not_called()
        kalshi._throttle("write:2")
        sleep.assert_called_once_with(.5)


def test_fast_jev_asks_four_short_horizons_without_call_spacing(tmp_path):
    bot = make_bot(tmp_path)
    bot.update_runtime({"profit_mode": "fast_swing"}, "APPLY LIVE SETTINGS")
    bot.engine = ModelEngine()
    bot._entry_budget = lambda: 5.0
    bot._analysis_with_cache("TEST")
    grid = bot.engine.calls[-1]["swing_policies"]
    assert [int(p["horizon_seconds"]) for p in grid] == [10, 20, 30, 60]
    assert all(p["target_move_probability_points"] >= .06 for p in grid)
    assert bot._reserve_jev_call("TEST") is not None
    assert bot._reserve_jev_call("TEST") is not None


def test_stream_signal_forces_new_jev_snapshot_even_with_recent_cache(tmp_path):
    bot = make_bot(tmp_path)
    bot.update_runtime({"profit_mode": "fast_swing"}, "APPLY LIVE SETTINGS")
    bot.engine = ModelEngine()
    bot._entry_budget = lambda: 5.0
    bot._analysis_with_cache("TEST")
    bot._analysis_with_cache("TEST", force_refresh=True)
    assert len(bot.engine.calls) == 2


class PathStream:
    def __init__(self):
        self.quote = {"yes_ask": .50, "yes_bid": .48, "no_ask": .52, "no_bid": .50,
                      "market_stream_connected": True, "book_consistent": True,
                      "quote_event_age_ms": 1, "book_generation": 1}
        self.path = []
        self.connected = True
        self.dropped_until = None

    def snapshot(self, ticker):
        return self.quote

    def book_path(self, ticker, after_ts, through_ts):
        return [p for p in self.path if after_ts <= p["t"] <= through_ts]

    def book_path_state(self, ticker):
        return {"generation": 1, "connected": self.connected,
                "dropped_until": self.dropped_until}


def _forecasts(tmp_path):
    db = tmp_path / "forecasts.db"
    def connect():
        con = sqlite3.connect(db)
        con.row_factory = sqlite3.Row
        return con
    with connect() as con:
        SwingForecasts.ensure_schema(con)
    stream = PathStream()
    return SwingForecasts(connect, stream, .07, .005), stream, connect


def test_shadow_forecasts_label_declined_trades_and_censor_broken_paths(tmp_path):
    forecasts, stream, connect = _forecasts(tmp_path)
    analysis = {"ticker": "TEST", "asset": "BTC", "snapshot_id": "snap-1",
                "expiry_epoch": time.time()+100,
                "jev": {"regime": "chop", "_input_snapshot_id": "jev-saw-this",
                        "_quotes": dict(stream.quote),
                        "_swing_policy_grid": [{"id": "h10", "horizon_seconds": 10,
                                                "target_move_probability_points": .06,
                                                "stop_move_probability_points": .03}],
                        "swing_probabilities": {"h10": {"yes": .7, "no": .2}},
                        "swing_outcomes": {"h10": {
                            "yes": {"stop": .2, "timeout": .1},
                            "no": {"stop": .6, "timeout": .2}}}}}
    assert forecasts.record(analysis) == 2  # no live order was placed
    with connect() as con:
        rows = con.execute("SELECT * FROM swing_forecasts ORDER BY id").fetchall()
    assert all(row["actionable"] == 1 for row in rows)
    assert all(row["snapshot_id"] == "jev-saw-this" for row in rows)
    t = max(row["response_ts"] for row in rows)
    stream.path = [{"t": t+1, "yes_bid": .56, "no_bid": .50, "generation": 1}]
    assert forecasts.resolve(t+1) == 1
    with connect() as con:
        yes_row = con.execute("SELECT status,quote_path FROM swing_forecasts WHERE side='yes'").fetchone()
        assert yes_row["status"] == "target"
        assert SwingForecasts.decode_path(yes_row["quote_path"]) == stream.path
        assert con.execute("SELECT status FROM swing_forecasts WHERE side='no'").fetchone()[0] == "pending"
    stream.connected = False
    assert forecasts.resolve(t+11) == 1
    with connect() as con:
        assert con.execute("SELECT status FROM swing_forecasts WHERE side='no'").fetchone()[0] == "censored"


def test_calibration_deduplicates_correlated_forecasts(tmp_path):
    forecasts, _, connect = _forecasts(tmp_path)
    # Keep each correlated pair inside the same ten-second bucket.
    base = (int(time.time()) // 10) * 10 - 1000
    rows = []
    for i in range(29):
        for repeated in (0, 1):
            rows.append(("s", "TEST", "BTC", "chop", "yes", "h10", 10,
                         base+i*20+repeated, .7, "target"))
    with connect() as con:
        con.executemany("""INSERT INTO swing_forecasts
            (snapshot_id,ticker,asset,regime,side,policy_id,horizon_seconds,
             response_ts,jev_target_p,status,actionable,input_ts,deadline_ts,
             entry_ask,entry_bid,target_bid,stop_bid,jev_stop_p,jev_timeout_p)
             VALUES (?,?,?,?,?,?,?,?,?,?,1,0,0,.5,.48,.56,.47,.2,.1)""", rows)
    assert forecasts.calibration("BTC", "chop", "yes", "h10", 10, .7) is None
    with connect() as con:
        con.execute("""INSERT INTO swing_forecasts
            (snapshot_id,ticker,asset,regime,side,policy_id,horizon_seconds,
             response_ts,jev_target_p,status,actionable,input_ts,deadline_ts,
             entry_ask,entry_bid,target_bid,stop_bid,jev_stop_p,jev_timeout_p)
             VALUES ('s','TEST','BTC','chop','yes','h10',10,?,.7,'stop',1,0,0,.5,.48,.56,.47,.2,.1)""",
                    (base+600,))
    forecasts._calibration_cache.clear()
    result = forecasts.calibration("BTC", "chop", "yes", "h10", 10, .7)
    assert result["n"] == 30
    assert result["target_lower"] < 29/30
    assert result["stop_share"] > 0


def test_execution_samples_reduce_fast_ranking_value(tmp_path):
    bot = make_bot(tmp_path)
    bot.update_runtime({"profit_mode": "fast_swing"}, "APPLY LIVE SETTINGS")
    for i in range(20):
        bot._record_execution_sample(asset="BTC", ticker="TEST", side="yes",
                                     action="entry", requested_qty=10,
                                     filled_qty=0 if i < 10 else 10,
                                     quoted_price=.5, fill_price=None if i < 10 else .5,
                                     latency_seconds=.1)
        bot._record_execution_sample(asset="BTC", ticker="TEST", side="yes",
                                     action="exit", requested_qty=10, filled_qty=10,
                                     quoted_price=.6, fill_price=.55,
                                     latency_seconds=.1)
    fill_probability, slippage = bot._execution_adjustments("BTC", "yes")
    assert fill_probability < .5
    assert slippage == pytest.approx(.05)


def test_fill_reconciliation_uses_exchange_fee_without_delaying_order(tmp_path):
    bot = make_bot(tmp_path)
    bot._ensure_fill_reconcile_thread = lambda: None
    bot._record_execution_sample(asset="BTC", ticker="TEST", side="yes",
                                 action="exit", requested_qty=2, filled_qty=2,
                                 quoted_price=.60, fill_price=.58,
                                 latency_seconds=.1, order_id="order-1")
    bot.k = SimpleNamespace(get_fills=lambda **kwargs: [
        {"order_id": "order-1", "count_fp": "1", "yes_price_dollars": ".57",
         "fee_cost": ".02"},
        {"order_id": "order-1", "count_fp": "1", "yes_price_dollars": ".55",
         "fee_cost": ".03"},
    ])
    assert bot._reconcile_execution_fills() == 0
    with bot._connect() as con:
        row = con.execute("SELECT * FROM execution_samples").fetchone()
    assert row["fill_price"] == pytest.approx(.56)
    assert row["actual_fee"] == pytest.approx(.05)
