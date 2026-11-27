from dataclasses import replace
from pathlib import Path
import time

from crypto_edge.autobot import CryptoAutoTrader
from crypto_edge.config import SETTINGS


class StubEngine:
    k = None


def make_bot(tmp_path):
    settings = replace(
        SETTINGS,
        db_path=str(Path(tmp_path) / "active.sqlite3"),
        min_robust_edge=0.035,
        enable_swing_strategy=True,
    )
    bot = CryptoAutoTrader(engine=StubEngine(), settings=settings)
    bot.update_runtime({"jev_economy_mode":False,"jev_min_call_interval_seconds":0,"jev_min_market_interval_seconds":0,"jev_max_cost_day":0}, "APPLY LIVE SETTINGS")
    return bot


def analysis(*, seconds=1800, model=.65, quant=.68, jev=.58, yes_ask=.50, yes_robust=.10,
             no_ask=.53, no_robust=-.20, setup=1.4, reliability=1.5, risk=2.0,
             preferred="wait", yes_swing=.55, no_swing=.45, scalp_action="wait",
             market_type="threshold"):
    return {
        "ticker": "KXBTC-TEST",
        "event_ticker": "KXBTC-EVENT",
        "series_ticker": "KXBTC" if market_type == "threshold" else "KXBTC15M",
        "market_type": market_type,
        "asset": "BTC",
        "threshold": 84000.0,
        "close_time": "2099-01-01T00:00:00Z",
        "seconds_to_expiry": seconds,
        "snapshot_id": "ABC123",
        "price": {
            "source": "CF Benchmarks BRTI 5Hz via Kalshi WebSocket",
            "proxy": False,
            "exact_cf_5hz": True,
            "exact_cf_live": True,
            "cf_stream_age_seconds": 0.1,
            "cf_source_age_seconds": 0.1,
            "cf_5hz_stream_age_seconds": 0.1,
            "cf_5hz_source_age_seconds": 0.1,
            "cf_stream_connected": True,
            "points": 200,
        },
        "market": {
            "yes_ask": yes_ask, "yes_bid": max(0.01, yes_ask-.02), "yes_ask_size": 50,
            "no_ask": no_ask, "no_bid": max(0.01, no_ask-.02), "no_ask_size": 50,
            "spread": .02,
        },
        "model_p_above": model,
        "quant_p_above": quant,
        "jev_p_above": jev,
        "yes_gate": {"pass": yes_robust >= .035, "robust_edge": yes_robust, "raw_edge": model-yes_ask},
        "no_gate": {"pass": no_robust >= .035, "robust_edge": no_robust, "raw_edge": (1-model)-no_ask},
        "state_digest": {
            "setup_quality": setup,
            "data_reliability": reliability,
            "adverse_move_risk": risk,
            "regime": "chop",
            "preferred_action": preferred,
            "scalp_action": scalp_action,
            "yes_swing_probability": yes_swing,
            "no_swing_probability": no_swing,
        },
    }


def test_threshold_market_can_trade_30_minutes_out(tmp_path):
    bot = make_bot(tmp_path)
    a = analysis(seconds=1800, yes_robust=.10, preferred="wait", setup=1.4)
    c = bot._candidate_from_analysis(a)
    assert c is not None
    assert c.strategy == "settlement"
    assert c.side == "yes"


def test_price_relative_edge_not_blocked_by_probability_under_54_percent(tmp_path):
    bot = make_bot(tmp_path)
    a = analysis(model=.40, quant=.42, jev=.38, yes_ask=.20, yes_robust=.11, preferred="wait")
    c = bot._candidate_from_analysis(a)
    assert c is not None
    assert c.side == "yes"
    assert c.model_probability == .40


def test_swing_strategy_can_enter_without_settlement_gate(tmp_path):
    bot = make_bot(tmp_path)
    a = analysis(
        seconds=600,
        market_type="15m",
        model=.58,
        quant=.57,
        jev=.60,
        yes_ask=.50,
        yes_robust=.01,
        preferred="wait",
        yes_swing=.90,
        scalp_action="buy_yes",
        setup=1.2,
        reliability=1.6,
    )
    c = bot._candidate_from_analysis(a)
    assert c is not None
    assert c.strategy == "swing"
    assert c.side == "yes"
    assert c.swing_probability == .90


def test_wide_bid_gap_is_not_a_trade(tmp_path):
    bot = make_bot(tmp_path)
    a = analysis(seconds=600, market_type="15m", yes_robust=.12, preferred="buy_yes", yes_ask=.50)
    a["market"]["yes_bid"] = 0.40
    c = bot._candidate_from_analysis(a)
    assert c is None
    text = " ".join(
        reason
        for d in a["eligibility"]["diagnostics"]
        for reason in d.get("settlement_blockers", [])
    )
    assert "eats the stop" in text


def test_jev_must_agree_with_the_side(tmp_path):
    bot = make_bot(tmp_path)
    a = analysis(
        seconds=600,
        market_type="15m",
        model=.90,
        quant=.90,
        jev=.50,
        yes_ask=.55,
        yes_robust=.20,
        preferred="buy_no",
        yes_swing=.40,
    )
    c = bot._candidate_from_analysis(a)
    assert c is None
    text = " ".join(
        reason
        for d in a["eligibility"]["diagnostics"]
        if d.get("side") == "yes"
        for reason in d.get("settlement_blockers", [])
    )
    assert "Jev prefers" in text


def test_recent_stop_blocks_the_same_contract(tmp_path):
    bot = make_bot(tmp_path)
    with bot._connect() as con:
        con.execute(
            """INSERT INTO positions(
                ticker,event_ticker,asset,side,qty,entry_price,entry_fee,entry_total,entry_ts,
                model_probability,quant_probability,jev_probability,robust_edge,status,exit_ts,realized_pnl
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,'closed',?,?)""",
            ("KXBTC-TEST", "E", "BTC", "yes", 3, 0.50, 0.02, 1.52, time.time()-30,
             0.7, 0.7, 0.7, 0.1, time.time()-5, -0.40),
        )
    assert bot._loss_cooldown_active("KXBTC-TEST") is True
    assert bot._loss_cooldown_active("KXETH-OTHER") is False


def test_recent_loss_blocks_another_strike_in_the_same_event(tmp_path):
    bot = make_bot(tmp_path)
    with bot._connect() as con:
        con.execute(
            """INSERT INTO positions(
                ticker,event_ticker,asset,side,qty,entry_price,entry_fee,entry_total,entry_ts,
                model_probability,quant_probability,jev_probability,robust_edge,status,exit_ts,realized_pnl
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,'closed',?,?)""",
            ("KXBTC-EVENT-OLD", "KXBTC-EVENT", "BTC", "no", 1, .50, .01, .51, time.time()-30,
             .6, .6, .6, .1, time.time()-5, -.10),
        )
    assert bot._loss_cooldown_active("KXBTC-EVENT-NEW", "KXBTC-EVENT") is True
    assert bot._loss_cooldown_active("KXBTC-OTHER", "KXBTC-OTHER-EVENT") is False


def test_ui_diagnostics_explain_block(tmp_path):
    bot = make_bot(tmp_path)
    a = analysis(seconds=910, market_type="15m", yes_robust=.20)
    c = bot._candidate_from_analysis(a)
    assert c is None
    assert a["eligibility"]["eligible"] is False
    text = " ".join(
        reason
        for d in a["eligibility"]["diagnostics"]
        for reason in d.get("settlement_blockers", [])
    )
    assert "entry window" in text

def test_jev_cap_zero_is_unlimited(tmp_path):
    settings = replace(
        SETTINGS,
        db_path=str(Path(tmp_path) / "unlimited.sqlite3"),
        jev_max_calls_hour=0,
        jev_max_calls_day=0,
    )
    bot = CryptoAutoTrader(engine=StubEngine(), settings=settings)
    with bot._connect() as con:
        con.execute(
            "INSERT INTO jev_calls(ts,ticker,input_tokens,estimated_cost_usd) VALUES(?,?,?,?)",
            (time.time(), "KXBTC-OLD", 10, 0.0),
        )
    assert bot._can_call_jev() is True
    assert bot._jev_budget()["unlimited_hour"] is True
    bot.update_runtime(
        {"jev_max_calls_hour": 1, "jev_max_calls_day": 5},
        confirmation="APPLY LIVE SETTINGS",
    )
    assert bot._can_call_jev() is False


def test_exhausted_jev_budget_still_prices_a_new_contract(tmp_path):
    settings = replace(
        SETTINGS,
        db_path=str(Path(tmp_path) / "quant.sqlite3"),
        min_robust_edge=0.035,
        jev_max_calls_hour=1,
        enable_swing_strategy=True,
    )
    bot = CryptoAutoTrader(engine=StubEngine(), settings=settings)
    with bot._connect() as con:
        con.execute(
            "INSERT INTO jev_calls(ts,ticker,input_tokens,estimated_cost_usd) VALUES(?,?,?,?)",
            (time.time(), "KXBTC15M-OLD", 10, 0.0),
        )

    def analyze(ticker, **kwargs):
        payload = analysis(
            seconds=600,
            market_type="15m",
            model=.62,
            quant=.62,
            jev=.62,
            yes_ask=.50,
            yes_robust=.01,
            preferred="wait",
            yes_swing=None,
            no_swing=None,
            setup=2.0,
            reliability=2.2,
        )
        payload["ticker"] = ticker
        payload["quant_p_above"] = .62
        payload["price"] = {"latest": 84100.0, "source": "test", "proxy": False, "points": 200}
        payload["features"] = {
            "return_60s_bps": 40.0,
            "short_slope_bps_per_sample": 3.0,
            "kalshi_book_imbalance": 0.6,
            "kalshi_trade_momentum": 0.05,
        }
        payload["model_state"] = {"ticker": ticker}
        return payload

    bot.update_runtime({"jev_economy_mode":False}, "APPLY LIVE SETTINGS")
    bot.engine.analyze = analyze
    out = bot._analysis_with_cache("KXBTC15M-TEST")
    assert out is not None
    assert out["jev"]["_quant_only"] is True
    assert out["state_digest"]["yes_swing_probability"] > 0.58
    candidate = bot._candidate_from_analysis(out)
    assert candidate is None  # Uncalibrated quant heuristics are not Jev path forecasts.
    again = bot._analysis_with_cache("KXBTC15M-TEST")
    assert again is not None


def test_live_entry_sql_accepts_strategy_columns(tmp_path):
    class K:
        def get_balance(self): return {"balance_dollars": "25.00", "portfolio_value_dollars": "25.00"}
        def rate_stats(self): return {"requests": 0, "429s": 0, "retries": 0}
        def exchange_index_for_market(self, ticker): return 2
        def buy_outcome(self, ticker, side, qty, ask):
            return {"fill_count": qty, "average_fill_price": ask if side == "yes" else 1-ask, "order_id": "ENTRY1"}
    class E:
        k = K()
    settings = replace(SETTINGS, db_path=str(Path(tmp_path)/"entry.sqlite3"))
    bot = CryptoAutoTrader(engine=E(), settings=settings)
    c = bot._candidate_from_analysis(analysis(seconds=600, market_type="15m", yes_robust=.10, preferred="buy_yes"))
    assert c is not None
    bot.entries_enabled = True
    fresh = analysis(seconds=600, market_type="15m", yes_robust=.10, preferred="buy_yes")
    fresh["price"]["latest"] = 84000
    bot._cache_put(c.ticker, fresh)
    bot.engine.analyze = lambda ticker, **kwargs: fresh
    assert bot._enter(c)
    rows = [r for r in bot.positions() if r["status"] == "open"]
    assert len(rows) == 1
    assert rows[0]["strategy"] in {"settlement", "swing"}
