import tempfile
import time
import unittest
from dataclasses import replace
from pathlib import Path

import numpy as np

from crypto_edge.config import SETTINGS
from crypto_edge.forecaster import forecast_settlement_ensemble
from crypto_edge.kalshi import Kalshi
from crypto_edge.risk import gate
from crypto_edge.autobot import Candidate, CryptoAutoTrader


class RiskTests(unittest.TestCase):
    def test_probability_is_not_the_same_as_value(self):
        overpriced = gate(
            side_probability=0.60, ask=0.70,
            quant_probability=0.60, jev_probability=0.60,
            spread=0.0, data_proxy=False, data_age_seconds=0,
            setup_quality=4, reliability_score=4, min_edge=0.06,
        )
        cheap = gate(
            side_probability=0.40, ask=0.20,
            quant_probability=0.40, jev_probability=0.40,
            spread=0.0, data_proxy=False, data_age_seconds=0,
            setup_quality=4, reliability_score=4, min_edge=0.06,
        )
        self.assertFalse(overpriced["pass"])
        self.assertTrue(cheap["pass"])
        self.assertGreater(cheap["robust_edge"], 0)


class ForecastTests(unittest.TestCase):
    def test_deterministic_and_threshold_monotonic(self):
        now = 1_800_000_000.0
        ts = np.arange(now - 360, now, 1.0)
        px = 100 + np.sin(np.arange(len(ts)) / 15.0) * 0.03 + np.linspace(0, 0.12, len(ts))
        a = forecast_settlement_ensemble(
            timestamps=ts, prices=px, threshold=100.0,
            expiry_epoch=now + 120, paths=4000, seed=123, now_epoch=now,
        )
        b = forecast_settlement_ensemble(
            timestamps=ts, prices=px, threshold=100.0,
            expiry_epoch=now + 120, paths=4000, seed=123, now_epoch=now,
        )
        higher = forecast_settlement_ensemble(
            timestamps=ts, prices=px, threshold=100.5,
            expiry_epoch=now + 120, paths=4000, seed=123, now_epoch=now,
        )
        self.assertAlmostEqual(a.p_above, b.p_above, places=12)
        self.assertAlmostEqual(a.p50, b.p50, places=12)
        self.assertGreaterEqual(a.p_above, higher.p_above)

    def test_five_hz_observations_are_counted_once_per_settlement_second(self):
        now = 1_800_000_000.0
        ts = np.arange(now - 50, now, 0.2)
        px = np.full(len(ts), 100.0)
        forecast = forecast_settlement_ensemble(
            timestamps=ts, prices=px, threshold=100.0,
            expiry_epoch=now + 10, paths=3000, seed=4, now_epoch=now,
        )
        self.assertGreaterEqual(forecast.observed_settlement_points, 49)
        self.assertLessEqual(forecast.observed_settlement_points, 51)


class OrderMappingTests(unittest.TestCase):
    def test_yes_no_v2_mapping_and_reduce_only(self):
        settings = replace(
            SETTINGS,
            kalshi_api_key_id="test",
            kalshi_private_key_path="/tmp/not-used",
            enable_live_trading=True,
            autobot_arm="I_ACCEPT_REAL_MONEY_RISK",
        )
        k = Kalshi(settings)
        calls = []
        def fake_create(**kwargs):
            calls.append(kwargs)
            return kwargs
        k.create_v2_order = fake_create

        k.buy_outcome("T", "yes", 2, 0.41)
        k.buy_outcome("T", "no", 2, 0.36)
        k.sell_outcome("T", "yes", 1, 0.52)
        k.sell_outcome("T", "no", 1, 0.62)

        self.assertEqual(calls[0]["book_side"], "bid")
        self.assertAlmostEqual(calls[0]["yes_price"], 0.41)
        self.assertEqual(calls[1]["book_side"], "ask")
        self.assertAlmostEqual(calls[1]["yes_price"], 0.64)
        self.assertTrue(calls[2]["reduce_only"])
        self.assertEqual(calls[2]["book_side"], "ask")
        self.assertTrue(calls[3]["reduce_only"])
        self.assertEqual(calls[3]["book_side"], "bid")
        self.assertAlmostEqual(calls[3]["yes_price"], 0.38)


class FakeK:
    def rate_stats(self):
        return {"requests": 0, "429s": 0, "retries": 0}
    def get_balance(self):
        return {"balance": 2538, "portfolio_value": 2538}


class FakeEngine:
    def __init__(self):
        self.k = FakeK()


class AllocationAndLedgerTests(unittest.TestCase):
    def make_bot(self):
        td = tempfile.TemporaryDirectory()
        settings = replace(SETTINGS, db_path=str(Path(td.name) / "bot.sqlite3"))
        bot = CryptoAutoTrader(engine=FakeEngine(), settings=settings)
        bot._tmpdir = td
        return bot

    def test_order_size_is_capped_by_shard_cash(self):
        bot = self.make_bot()
        bot.update_runtime(
            {"allocation_mode": "usd", "allocation_value": 20, "max_trade_fraction": 1, "max_contracts_per_order": 50},
            confirmation="APPLY LIVE SETTINGS",
        )
        bot.shard_cash = lambda index, force=False: 3.0
        bot._entry_budget = lambda: 12.0
        c = Candidate(
            ticker="KXBTC-X", strategy="settlement", event_ticker="E", asset="BTC", side="yes",
            threshold=1, close_time=None, seconds_to_close=100, model_probability=0.7,
            quant_probability=0.7, jev_probability=0.7, ask=0.48, bid=0.46, visible_depth=100,
            robust_edge=0.1, raw_edge=0.1, spread=0.02, setup_quality=3, data_reliability=3,
            adverse_move_risk=0.1, regime=None, snapshot_id="s", price_source="cf", price_proxy=False,
        )
        qty = bot._position_size(c, 2)
        self.assertGreaterEqual(qty, 1)
        self.assertLessEqual(qty * 0.48, 3.0)
        self.assertLess(qty, 25)

    def test_legacy_balance_is_always_cents(self):
        bot = self.make_bot()
        self.assertAlmostEqual(bot.account_cash(force=True), 25.38, places=2)
        bot.update_runtime(
            {"allocation_mode": "usd", "allocation_value": 10},
            confirmation="APPLY LIVE SETTINGS",
        )
        self.assertAlmostEqual(bot.allocated_capital(), 10.0, places=2)
        bot.update_runtime(
            {"allocation_mode": "percent", "allocation_value": 25},
            confirmation="APPLY LIVE SETTINGS",
        )
        self.assertAlmostEqual(bot.allocated_capital(), 6.345, places=3)

    def _insert_closed(self, bot, rows):
        with bot._connect() as con:
            for i, pnl in enumerate(rows):
                con.execute(
                    """INSERT INTO positions(ticker,event_ticker,asset,side,qty,entry_price,entry_fee,entry_total,entry_ts,model_probability,quant_probability,jev_probability,robust_edge,status,exit_ts,realized_pnl) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,'closed',?,?)""",
                    (f"T{time.time_ns()}-{i}", f"E{i}", "BTC", "yes", 1, .5, 0, .5, time.time()-50+i, .6, .6, .6, .1, time.time()-10+i, pnl),
                )

    def test_small_losses_and_survival_window_do_not_kill(self):
        bot = self.make_bot()
        bot.session_started_ts = time.time() - 100
        bot.update_runtime(
            {
                "allocation_mode": "usd",
                "allocation_value": 10,
                "survival_min_trades": 3,
                "survival_require_positive": True,
                "session_loss_limit_pct": 0.15,
                "max_drawdown_pct": 0.12,
                "max_consecutive_losses": 3,
                "rolling_loss_kill_pct": 0.05,
            },
            confirmation="APPLY LIVE SETTINGS",
        )
        bot._state_set("consecutive_losses", 5)
        self._insert_closed(bot, (0.05, -0.40, -0.40, -0.40, -0.40))
        bot._check_kill_conditions()
        self.assertFalse(bot.is_killed)

    def test_kills_only_after_ninety_percent_and_reset_holds(self):
        bot = self.make_bot()
        bot.session_started_ts = time.time() - 100
        bot.running = True
        bot.entries_enabled = True
        bot.update_runtime(
            {"allocation_mode": "usd", "allocation_value": 10},
            confirmation="APPLY LIVE SETTINGS",
        )
        self._insert_closed(bot, (-9.0,))
        bot._check_kill_conditions()
        self.assertTrue(bot.is_killed)
        self.assertFalse(bot.entries_enabled)
        bot.reset_kill("RESET CRYPTO KILL")
        self.assertFalse(bot.is_killed)
        self.assertTrue(bot.entries_enabled)
        bot._check_kill_conditions()
        self.assertFalse(bot.is_killed)


if __name__ == "__main__":
    unittest.main()

class V2ShardRoutingTests(unittest.TestCase):
    def test_create_v2_order_routes_market_exchange_index(self):
        settings = replace(
            SETTINGS,
            kalshi_api_key_id="test",
            kalshi_private_key_path="/tmp/not-used",
            enable_live_trading=True,
            autobot_arm="I_ACCEPT_REAL_MONEY_RISK",
        )
        k = Kalshi(settings)
        k._exchange_index_cache["KXBTC15M-X"] = 2
        captured = {}
        def fake_post(path, body, *, bucket="write"):
            captured["path"] = path
            captured["body"] = body
            captured["bucket"] = bucket
            return {"order_id": "o1", "fill_count": "1.00", "remaining_count": "0.00"}
        k.auth_post = fake_post
        result = k.create_v2_order(
            ticker="KXBTC15M-X", book_side="ask", contracts=3, yes_price=0.37
        )
        self.assertEqual(captured["path"], "/trade-api/v2/portfolio/events/orders")
        self.assertEqual(captured["body"]["exchange_index"], 2)
        self.assertEqual(captured["body"]["side"], "ask")
        self.assertEqual(captured["body"]["count"], "3.00")
        self.assertEqual(captured["body"]["price"], "0.3700")
        self.assertEqual(captured["bucket"], "write:2")
        self.assertEqual(result["_exchange_index"], 2)

    def test_create_v2_order_resolves_exchange_index_from_market(self):
        settings = replace(
            SETTINGS,
            kalshi_api_key_id="test",
            kalshi_private_key_path="/tmp/not-used",
            enable_live_trading=True,
            autobot_arm="I_ACCEPT_REAL_MONEY_RISK",
        )
        k = Kalshi(settings)
        k.get_market = lambda ticker: {"ticker": ticker, "exchange_index": 2}
        captured = {}
        k.auth_post = lambda path, body, *, bucket="write": captured.setdefault("body", body) or {}
        k.create_v2_order(ticker="KXETH15M-X", book_side="bid", contracts=1, yes_price=0.44)
        self.assertEqual(captured["body"]["exchange_index"], 2)
