from __future__ import annotations

import math

import pytest

from crypto_edge.laya_bot import (
    LayaBookBot, LayaConfig, LayaDecider, interpret_laya, min_profitable_bid, round_trip_net,
)


def market(ticker="KXGAME-A", *, yes_bid="0.40", yes_ask="0.41", size="20"):
    return {
        "ticker": ticker, "series_ticker": "KXGAME", "event_ticker": "KXGAME",
        "market_type": "binary", "title": "Game result", "rules_primary": "Official league result",
        "close_time": "2099-01-01T00:00:00Z",
        "yes_bid_dollars": yes_bid, "yes_ask_dollars": yes_ask,
        "yes_bid_size_fp": size, "yes_ask_size_fp": size,
        "no_bid_size_fp": size, "no_ask_size_fp": size,
    }


class BookAPI:
    def __init__(self, pages, book):
        self.pages = list(pages)
        self.book = dict(book)
        self.orders = []
        self.page_calls = 0

    def market_page(self, *, cursor, limit, mve_filter):
        self.page_calls += 1
        if not self.pages:
            return [], ""
        return self.pages.pop(0)

    def top_of_book(self, ticker):
        return dict(self.book)

    def get_balance(self):
        return {"balance_dollars": 100}

    def buy_outcome(self, ticker, side, qty, ask, exchange_index=None):
        self.orders.append(("buy", ticker, side, qty, ask))
        return {"order_id": "buy-1"}

    def sell_outcome(self, ticker, side, qty, bid, exchange_index=None):
        self.orders.append(("sell", ticker, side, qty, bid))
        return {"order_id": "sell-1"}


class Scripted:
    def __init__(self, decision):
        self.decision = decision
        self.calls = []

    def decide(self, states):
        self.calls.append(list(states))
        return [dict(self.decision) for _ in states]


def config(tmp_path):
    return LayaConfig(status_path=str(tmp_path / "laya_status.json"), paper_cash=100)


def buy_decision():
    return {"action": "buy_yes", "confidence": 0.91, "quick_exit": 0.8,
            "low_confidence": False, "tradable": True, "model": "english"}


def live_book(ask=0.41, bid=0.40):
    return {
        "yes_bid": bid, "yes_ask": ask, "yes_bid_size": 20, "yes_ask_size": 20,
        "no_bid": round(1 - ask, 2), "no_ask": round(1 - bid, 2),
        "no_bid_size": 20, "no_ask_size": 20,
    }


def test_full_book_is_one_batch_and_unchanged_quotes_are_not_sent_again(tmp_path):
    pages = [([market("KXGAME-A"), market("KXOTHER-B", yes_bid="0.30", yes_ask="0.31")], "next"),
             ([market("KXWEATHER-C", yes_bid="0.22", yes_ask="0.23")], "")]
    api = BookAPI(pages, live_book())
    decider = Scripted({"action": "wait", "confidence": 0.4, "quick_exit": 0.2,
                        "low_confidence": False, "tradable": False, "model": "english"})
    cfg = config(tmp_path)
    cfg.pages_per_tick = 20
    bot = LayaBookBot(api, decider, cfg, armed=False)
    first = bot.tick(now=1_700_000_000)
    assert first["pages"] == 2
    assert first["markets"] == 3
    assert first["laya_batches"] == 1
    assert first["laya_requests"] == 3
    assert len(decider.calls) == 1
    assert len(decider.calls[0]) == 3
    assert api.orders == []
    second_pages = [([market("KXGAME-A"), market("KXOTHER-B", yes_bid="0.30", yes_ask="0.31"),
                      market("KXWEATHER-C", yes_bid="0.22", yes_ask="0.23")], "")]
    api.pages = second_pages
    second = bot.tick(now=1_700_000_001)
    assert second["laya_requests"] == 0
    assert second["skipped_unchanged_book"] == 3
    assert len(decider.calls) == 1


def test_buy_uses_the_live_ask_and_a_profitable_bid_exits_at_that_bid(tmp_path):
    api = BookAPI([([market()], "")], live_book(ask=0.41, bid=0.40))
    bot = LayaBookBot(api, Scripted(buy_decision()), config(tmp_path), armed=True)
    report = bot.tick(now=1_700_000_000)
    assert len(report["orders"]) == 1
    assert api.orders == [("buy", "KXGAME-A", "yes", 10, 0.41)]
    assert "KXGAME-A" in bot.positions
    target = bot.positions["KXGAME-A"]["exit_bid"]
    assert target > 0.41
    api.book = live_book(ask=0.41, bid=round(target - 0.01, 2))
    assert bot.exit_open_positions(now=1_700_000_001) == []
    assert api.orders == [("buy", "KXGAME-A", "yes", 10, 0.41)]
    api.book = live_book(ask=0.41, bid=target)
    closed = bot.exit_open_positions(now=1_700_000_002)
    assert closed == [{"ticker": "KXGAME-A", "side": "yes", "reason": "book_profit", "bid": target}]
    assert api.orders[-1] == ("sell", "KXGAME-A", "yes", 10, target)
    assert round_trip_net(0.41, target, 10, 0.07) > 0
    assert bot.positions == {}


def test_hold_ends_by_selling_the_current_bid(tmp_path):
    api = BookAPI([([market()], "")], live_book())
    cfg = config(tmp_path)
    cfg.max_hold_seconds = 15
    bot = LayaBookBot(api, Scripted(buy_decision()), cfg, armed=True)
    bot.tick(now=1_000)
    api.book = live_book(ask=0.41, bid=0.40)
    closed = bot.exit_open_positions(now=1_000 + 15)
    assert closed[0]["reason"] == "hold_done"
    assert api.orders[-1][0] == "sell"
    assert api.orders[-1][-1] == 0.40


def test_open_position_is_not_sent_back_to_laya(tmp_path):
    api = BookAPI([([market()], "")], live_book())
    decider = Scripted(buy_decision())
    bot = LayaBookBot(api, decider, config(tmp_path), armed=False)
    bot.tick(now=1_700_000_000)
    api.pages = [([market()], "")]
    again = bot.tick(now=1_700_000_001)
    assert again["laya_requests"] == 0
    assert again["skipped_open"] == 1
    assert len(decider.calls) == 1
    assert len(bot.positions) == 1


def test_listing_with_only_yes_size_still_reaches_laya(tmp_path):
    row = market()
    row.pop("no_bid_size_fp")
    row.pop("no_ask_size_fp")
    api = BookAPI([([row], "")], live_book())
    decider = Scripted(buy_decision())
    bot = LayaBookBot(api, decider, config(tmp_path), armed=False)
    report = bot.tick(now=1_700_000_000)
    assert report["laya_requests"] == 1
    assert report["orders"][0]["qty"] == 10


def test_sweep_resumes_the_cursor_and_a_repeated_cursor_ends_it(tmp_path):
    class CursorAPI(BookAPI):
        def __init__(self):
            super().__init__([], live_book())
            self.seen = []

        def market_page(self, *, cursor, limit, mve_filter):
            self.page_calls += 1
            self.seen.append(cursor)
            if cursor == "":
                return [market("KXGAME-A")], "page-2"
            if cursor == "page-2":
                return [market("KXOTHER-B", yes_bid="0.30", yes_ask="0.31")], "page-2"

    api = CursorAPI()
    decider = Scripted({"action": "wait", "confidence": 0.2, "quick_exit": 0.1,
                        "low_confidence": False, "tradable": False, "model": "english"})
    cfg = config(tmp_path)
    cfg.pages_per_tick = 1
    bot = LayaBookBot(api, decider, cfg, armed=False)
    first = bot.tick(now=1_700_000_000)
    assert first["sweep_done"] is False
    assert first["markets"] == 1
    assert api.seen == [""]
    second = bot.tick(now=1_700_000_001)
    assert second["sweep_done"] is True
    assert api.seen == ["", "page-2"]
    assert second["markets"] == 1


def test_cursor_stops_and_combos_never_reach_the_model(tmp_path):
    combo = {**market("COMBO-A"), "mve_collection_ticker": "MVE"}
    api = BookAPI([([market(), combo], "")], live_book())
    decider = Scripted(buy_decision())
    bot = LayaBookBot(api, decider, config(tmp_path), armed=False)
    report = bot.tick(now=1_700_000_000)
    assert api.page_calls == 1
    assert report["markets"] == 2
    assert report["laya_requests"] == 1
    assert report["rejected"]["combo contract"] == 1


def test_low_confidence_and_incomplete_answers_abstain():
    low = interpret_laya({
        "answers": {
            "scalp_action": {"choice": "buy_yes", "answer_confidence": 0.4, "low_confidence": True},
            "quick_exit": {"noul": 0.99},
        }
    }, min_quick=0.55)
    assert low["action"] == "wait"
    assert low["tradable"] is False
    broken = interpret_laya({"answers": {"scalp_action": {"choice": "buy_yes"}}}, min_quick=0.55)
    assert broken["tradable"] is False
    ready = interpret_laya({
        "answers": {
            "scalp_action": {"choice": "buy_no", "answer_confidence": 0.88},
            "quick_exit": {"noul": 0.55},
        },
        "routing": {"model": "multilingual"},
    }, min_quick=0.55)
    assert ready["tradable"] is True
    assert ready["action"] == "buy_no"
    assert ready["model"] == "multilingual"


def test_fee_exit_is_the_first_bid_that_nets_a_profit():
    exit_bid = min_profitable_bid(0.41, 1, 0.07)
    assert exit_bid is not None
    assert round_trip_net(0.41, exit_bid, 1, 0.07) > 0
    assert round_trip_net(0.41, round(exit_bid - 0.01, 2), 1, 0.07) <= 0
    assert min_profitable_bid(0.98, 1, 0.07) is None or min_profitable_bid(0.98, 1, 0.07) <= 0.99


class FakeRouter:
    def __init__(self):
        self.calls = []

    def predict_batch(self, requests, **kwargs):
        self.calls.append((requests, kwargs))
        return [{
            "answers": {
                "scalp_action": {"choice": "wait", "answer_confidence": 0.2},
                "quick_exit": {"noul": 0.1},
            },
            "routing": {"model": "english"},
        } for _ in requests]


def test_decider_sends_the_whole_book_in_one_batch():
    router = FakeRouter()
    decider = LayaDecider(router, LayaConfig(min_confidence=0.7, batch_size=8, min_quick=0.55))
    parsed = decider.decide(["book one", "book two"])
    assert len(router.calls) == 1
    requests, kwargs = router.calls[0]
    assert len(requests) == 2
    assert kwargs["batch_size"] == 8
    assert kwargs["sort_by_length"] is True
    assert kwargs["min_confidence"] == pytest.approx(0.7)
    assert [row["action"] for row in parsed] == ["wait", "wait"]
    assert all(math.isfinite(row["latency_ms"]) for row in parsed)


def test_one_page_is_decided_before_the_rest_of_the_book(tmp_path):
    pages = [([market("KXGAME-A")], "next"),
             ([market("KXOTHER-B", yes_bid="0.30", yes_ask="0.31")], "")]
    api = BookAPI(pages, live_book())
    decider = Scripted({"action": "wait", "confidence": 0.2, "quick_exit": 0.1,
                        "low_confidence": False, "tradable": False, "model": "english"})
    bot = LayaBookBot(api, decider, config(tmp_path), armed=False)
    first = bot.tick(now=1_700_000_000)
    assert first["pages"] == 1
    assert first["markets"] == 1
    assert first["laya_requests"] == 1
    assert first["sweep_done"] is False
    second = bot.tick(now=1_700_000_001)
    assert second["markets"] == 1
    assert second["laya_requests"] == 1
    assert second["sweep_done"] is True


def test_wide_spread_still_reaches_laya(tmp_path):
    api = BookAPI([([market(yes_bid="0.20", yes_ask="0.40")], "")], live_book(ask=0.40, bid=0.20))
    bot = LayaBookBot(api, Scripted(buy_decision()), config(tmp_path), armed=False)
    report = bot.tick(now=1_700_000_000)
    assert report["laya_requests"] == 1
    assert "spread wider than the exit band" not in report["rejected"]
    assert len(report["orders"]) == 1


def test_empty_paying_shard_does_not_order_or_abort(tmp_path):
    class ShardAPI(BookAPI):
        def get_balance(self):
            return {
                "balance_dollars": "5.00",
                "balance_breakdown": [
                    {"exchange_index": 0, "balance": "0.0000"},
                    {"exchange_index": 1, "balance": "5.0000"},
                ],
            }

    row = market()
    row["exchange_index"] = 0
    api = ShardAPI([([row], "")], live_book())
    bot = LayaBookBot(api, Scripted(buy_decision()), config(tmp_path), armed=True)
    report = bot.tick(now=1_700_000_000)
    assert report["markets"] == 1
    assert report["laya_requests"] == 1
    assert report["orders"] == []
    assert api.orders == []
    assert report["cash"] == 5
    assert report["shards"]["0"] == 0


def test_cash_on_another_shard_is_moved_before_the_buy(tmp_path):
    class ShardAPI(BookAPI):
        def __init__(self, pages, book):
            super().__init__(pages, book)
            self.transfers = []

        def get_balance(self):
            return {
                "balance_dollars": "0.0500",
                "balance_breakdown": [
                    {"exchange_index": 0, "balance": "0.0500"},
                    {"exchange_index": 1, "balance": "4.9500"},
                ],
            }

        def transfer_event_cash(self, source, dest, dollars):
            self.transfers.append((source, dest, dollars))
            return {}

    row = market()
    row["exchange_index"] = 0
    api = ShardAPI([([row], "")], live_book())
    bot = LayaBookBot(api, Scripted(buy_decision()), config(tmp_path), armed=True)
    report = bot.tick(now=1_700_000_000)
    assert api.transfers
    assert api.transfers[0][0] == 1 and api.transfers[0][1] == 0
    assert api.orders[0][0] == "buy"
    assert report["orders"][0]["qty"] >= 1
    assert report["orders"][0]["exchange_index"] == 0


def test_rejected_order_keeps_the_page_report(tmp_path):
    class RejectAPI(BookAPI):
        def __init__(self):
            super().__init__(
                [([market("KXGAME-A"), market("KXOTHER-B", yes_bid="0.30", yes_ask="0.31")], "")],
                live_book(),
            )
            self.buys = 0

        def buy_outcome(self, ticker, side, qty, ask, exchange_index=None):
            self.buys += 1
            raise RuntimeError("Kalshi POST insufficient_balance")

    api = RejectAPI()
    bot = LayaBookBot(api, Scripted(buy_decision()), config(tmp_path), armed=True)
    report = bot.tick(now=1_700_000_000)
    assert report["markets"] == 2
    assert report["laya_requests"] == 2
    assert report["orders"] == []
    assert api.buys == 1
    assert "insufficient_balance" in report["last_error"]
    assert bot.positions == {}
