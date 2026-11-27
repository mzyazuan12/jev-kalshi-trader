from unittest.mock import Mock
import time

import pytest

from test_active_candidates import make_bot


def market():
    return {
        "ticker": "KXBTC-LOW", "event_ticker": "KXBTC-EVENT", "asset": "BTC",
        "market_type": "15m", "threshold": 84000,
        "close_time": "2099-01-01T00:00:00Z", "seconds_to_close": 600,
    }


class QuotePath:
    def __init__(self):
        self.points = {}

    def quote_points(self, ticker):
        return list(self.points.get(str(ticker).upper(), []))


def book(ask=.92, bid=.91, *, fresh=True, bid_high=.97, no_ask=.12, no_bid=.10):
    return {
        "yes_ask": ask, "yes_bid": bid, "yes_ask_size": 20, "yes_bid_size": 20,
        "yes_bid_high": bid_high,
        "no_ask": no_ask, "no_bid": no_bid, "no_ask_size": 20, "no_bid_size": 20,
        "quote_source": "kalshi_ws_orderbook" if fresh else "kalshi_rest_orderbook",
        "market_stream_connected": fresh, "book_consistent": fresh,
        "quote_event_age_ms": 100,
    }


def seed_range(bot, ticker, *, low, high):
    """Two separate visits to `high`, with the live ask sitting in a later dip."""
    now = time.time()
    path = getattr(bot.engine, "market_stream", None)
    if not isinstance(path, QuotePath):
        path = QuotePath()
        bot.engine.market_stream = path
    points = []
    for age in range(70, -1, -1):
        bid = high if 63 <= age <= 70 or 24 <= age <= 39 else low
        yes_ask = min(.99, bid + .02)
        points.append({
            "t": now - age,
            "yes_bid": bid, "yes_ask": yes_ask,
            "no_bid": round(1 - yes_ask, 4), "no_ask": round(1 - bid, 4),
        })
    path.points[str(ticker).upper()] = points


def seed_bids(bot, ticker, bids):
    now = time.time()
    path = getattr(bot.engine, "market_stream", None)
    if not isinstance(path, QuotePath):
        path = QuotePath()
        bot.engine.market_stream = path
    points = []
    for offset, bid in enumerate(bids):
        age = len(bids) - 1 - offset
        yes_ask = min(.99, bid + .02)
        points.append({
            "t": now - age,
            "yes_bid": bid, "yes_ask": yes_ask,
            "no_bid": round(1 - yes_ask, 4), "no_ask": round(1 - bid, 4),
        })
    path.points[str(ticker).upper()] = points


def price_bot(tmp_path):
    bot = make_bot(tmp_path)
    bot.update_runtime({"profit_mode": "price_only"}, "APPLY LIVE SETTINGS")
    seed_range(bot, "KXBTC-LOW", low=.91, high=.97)
    bot.account_cash = lambda force=False: 15.0
    bot.shard_cash = lambda exchange_index, force=False: 15.0
    bot._fund_shard_for_entry = Mock()
    bot._record_execution_sample = Mock()
    bot.k = Mock()
    bot.k.top_of_book.return_value = book()
    bot.k.exchange_index_for_market.return_value = 0
    bot.k.buy_outcome.return_value = {"fill_count": 7, "average_fill_price": .92, "order_id": "BUY1"}
    bot.tracked_markets = [market()]
    return bot


def test_one_99_cent_contract_fits_in_a_one_dollar_order(tmp_path):
    bot = price_bot(tmp_path)
    assert bot._qty_affordable(.99, 1.00, 10) == 1
    assert bot._qty_affordable(.88, 1.00, 10) == 1
    assert bot._qty_affordable(.99, .50, 10) == 0


def test_small_shard_shortfall_is_moved_before_the_buy(tmp_path):
    bot = price_bot(tmp_path)
    bot._shard_balances = {0: 0.70, 1: 4.50}
    bot._balance_cache_value = 5.20
    bot._balance_cache_ts = time.time()
    del bot.shard_cash
    moves = []
    bot.k.transfer_event_cash = lambda src, dest, dollars: moves.append((src, dest, round(dollars, 2))) or {}
    bot._fund_shard_locked(0, 0.95)
    assert moves == [(1, 0, 0.25)]
    assert bot.shard_cash(0) >= 0.95

    moves.clear()
    bot._fund_shard_locked(2, 0.90)
    assert moves == [(1, 2, 0.90)]


def test_price_only_scan_never_calls_jev_or_quant_model(tmp_path):
    bot = price_bot(tmp_path)
    assert bot._reserve_jev_call("KXBTC-LOW") is None
    bot._analysis_with_cache = Mock(side_effect=AssertionError("Jev path called"))
    bot.engine.analyze = Mock(side_effect=AssertionError("quant model called"))
    bot._refresh_candidates_and_maybe_enter(allow_entries=False)
    assert bot.latest_candidates[0]["strategy"] == "price_only"
    assert bot.latest_candidates[0]["side"] == "yes"
    assert bot.latest_decisions[0]["action"] == "buy"
    assert bot.latest_decisions[0]["signal_source"] == "price_only"
    bot._analysis_with_cache.assert_not_called()
    bot.engine.analyze.assert_not_called()


@pytest.mark.parametrize("quote", [
    book(ask=.97, bid=.95, bid_high=.50),
    book(fresh=False),
    book(ask=.91, bid=.80),
    book(ask=.96, bid=.95, bid_high=.96),
])
def test_price_only_buys_above_90_without_peak_or_spread_limits(tmp_path, quote):
    bot = price_bot(tmp_path)
    bot.k.top_of_book.return_value = quote
    bot._refresh_candidates_and_maybe_enter(allow_entries=False)
    yes = next(d for d in bot.latest_decisions if d["side"] == "yes")
    assert yes["action"] == "buy"
    assert yes["ask"] > .90


def test_price_only_rejects_an_ask_at_or_below_90_cents(tmp_path):
    bot = price_bot(tmp_path)
    bot.k.top_of_book.return_value = book(ask=.90, bid=.89, bid_high=.96)
    bot._refresh_candidates_and_maybe_enter(allow_entries=False)
    assert not bot.latest_candidates
    assert "90¢" in bot.latest_decisions[0]["reason"]


def test_price_only_holds_a_profit_until_the_bid_reaches_98_cents(tmp_path):
    bot = price_bot(tmp_path)
    bot.entries_enabled = True
    bot._refresh_candidates_and_maybe_enter(allow_entries=True)
    bot.k.buy_outcome.assert_called_once()
    position = bot._open_positions()[0]
    assert position["strategy"] == "price_only"
    assert position["price_target"] is None
    assert position["jev_probability"] == 0

    bot.k.get_market.return_value = {"close_time": "2099-01-01T00:00:00Z"}
    bot.k.close_time.return_value = "2099-01-01T00:00:00Z"
    bot._exit_position = Mock(return_value=True)
    bot.k.top_of_book.return_value = book(ask=.97, bid=.96)
    bot._monitor_position(position)
    bot._exit_position.assert_not_called()

    bot.k.top_of_book.return_value = book(ask=.99, bid=.98)
    bot._monitor_position(position)
    bot._exit_position.assert_called_once_with(position["id"], .98, "reached_98c")


def test_price_only_holds_a_small_loss_and_cashes_out_half_the_stake(tmp_path):
    bot = price_bot(tmp_path)
    bot.entries_enabled = True
    bot._refresh_candidates_and_maybe_enter(allow_entries=True)
    with bot._connect() as con:
        con.execute("UPDATE positions SET entry_ts=entry_ts-30 WHERE status='open'")
    position = bot._open_positions()[0]
    bot.k.get_market.return_value = {"close_time": "2099-01-01T00:00:00Z"}
    bot.k.close_time.return_value = "2099-01-01T00:00:00Z"
    bot.k.top_of_book.return_value = book(ask=.82, bid=.80)
    real_exit = bot._exit_position
    bot._exit_position = Mock(return_value=True)
    bot._monitor_position(position)
    bot._exit_position.assert_not_called()

    bot.k.close_time.return_value = "2000-01-01T00:00:00Z"
    bot._monitor_position(position)
    bot._exit_position.assert_not_called()
    assert bot.journal(1)[0]["message"].startswith("Holding")

    assert real_exit(position["id"], .80, "pre_expiry_exit") is False
    assert real_exit(position["id"], .80, "lost_most_of_bet") is False
    bot.k.sell_outcome.assert_not_called()

    bot.k.close_time.return_value = "2099-01-01T00:00:00Z"
    bot._exit_position.reset_mock()
    bot.k.top_of_book.return_value = book(ask=.42, bid=.40)
    position = bot._open_positions()[0]
    bot._monitor_position(position)
    bot._exit_position.assert_called_once_with(position["id"], .40, "lost_most_of_bet")


def test_price_only_reports_position_limit_before_buy_signal(tmp_path):
    bot = price_bot(tmp_path)
    bot._open_positions = lambda: [{"ticker": f"T{i}", "entry_total": 0, "last_mark_pnl": 0}
                                   for i in range(bot.runtime()["max_open_positions"])]
    bot._refresh_candidates_and_maybe_enter(allow_entries=False)
    assert not bot.latest_candidates
    assert "Position limit reached" in bot.latest_decisions[0]["reason"]
    assert "no order submitted" in bot.latest_decisions[0]["reason"]


def test_price_only_partial_exit_keeps_target(tmp_path):
    bot = price_bot(tmp_path)
    bot.entries_enabled = True
    bot._refresh_candidates_and_maybe_enter(allow_entries=True)
    position = bot._open_positions()[0]
    bot.k.sell_outcome.return_value = {"fill_count": 3, "average_fill_price": .96,
                                       "order_id": "SELL1"}
    assert bot._exit_position(position["id"], .96, "book_profit")
    assert {p["price_target"] for p in bot.positions()} == {None}
    assert sum(p["status"] == "open" for p in bot.positions()) == 1


def test_price_only_pot_kill_percent_is_configurable(tmp_path):
    bot = price_bot(tmp_path)
    assert bot.runtime()["pot_kill_pct"] == .10
    bot.allocated_capital = lambda: 3
    bot._session_net_since_reset = lambda: -0.34
    bot.kill = Mock()
    bot._check_kill_conditions()
    bot.kill.assert_called_once()

    bot.kill.reset_mock()
    bot.update_runtime({"pot_kill_pct": .25}, "APPLY LIVE SETTINGS")
    bot._state_set("killed", "0")
    bot._check_kill_conditions()
    bot.kill.assert_not_called()
    bot._session_net_since_reset = lambda: -0.75
    bot._check_kill_conditions()
    bot.kill.assert_called_once()
    with pytest.raises(ValueError, match="pot_kill_pct"):
        bot.update_runtime({"pot_kill_pct": 0}, "APPLY LIVE SETTINGS")
    with pytest.raises(ValueError, match="pot_kill_pct"):
        bot.update_runtime({"pot_kill_pct": 1.5}, "APPLY LIVE SETTINGS")


def test_price_only_settled_contract_leaves_the_dashboard(tmp_path):
    bot = price_bot(tmp_path)
    bot.entries_enabled = True
    bot._refresh_candidates_and_maybe_enter(allow_entries=True)
    position = bot._open_positions()[0]
    bot.k.get_market.return_value = {"status": "finalized", "result": "no", "close_time": "2000-01-01T00:00:00Z"}
    bot._exchange_rows = []
    bot._monitor_position(position)
    assert bot._open_positions() == []
    closed = next(p for p in bot.positions() if p["id"] == position["id"])
    assert closed["exit_reason"] == "settlement"
    assert closed["realized_pnl"] == -closed["entry_total"]

    bot.entries_enabled = True
    bot.k.top_of_book.return_value = book()
    other = {**market(), "ticker": "KXBTC-OTHER", "event_ticker": "KXBTC-OTHER-EVENT"}
    seed_range(bot, "KXBTC-OTHER", low=.91, high=.97)
    bot.tracked_markets = [other]
    bot._refresh_candidates_and_maybe_enter(allow_entries=False)
    assert bot.latest_candidates
    assert "Position limit" not in bot.latest_decisions[0]["reason"]


def test_price_only_contract_count_or_half_the_allotment(tmp_path):
    bot = price_bot(tmp_path)
    bot.allocated_capital = lambda: 10.0
    bot.k.top_of_book.return_value = book(ask=.92, bid=.91)
    bot._refresh_candidates_and_maybe_enter(allow_entries=False)
    yes = next(d for d in bot.latest_decisions if d["side"] == "yes")
    assert yes["action"] == "buy"
    assert yes["estimated_qty"] >= 2
    assert yes["estimated_qty"] * .92 <= 5.01

    bot.update_runtime({"price_contracts": "2"}, "APPLY LIVE SETTINGS")
    bot._refresh_candidates_and_maybe_enter(allow_entries=False)
    yes = next(d for d in bot.latest_decisions if d["side"] == "yes")
    assert yes["estimated_qty"] == 2

    with pytest.raises(ValueError, match="price_contracts"):
        bot.update_runtime({"price_contracts": "lots"}, "APPLY LIVE SETTINGS")


def test_price_only_tracks_hourly_strikes_with_the_fifteen_minute_contracts(tmp_path):
    bot = price_bot(tmp_path)
    bot.engine.discover = lambda: {"markets": [
        {"ticker": "KXETH15M", "asset": "ETH", "market_type": "15m", "seconds_to_close": 400,
         "yes_ask": .91, "no_ask": .10, "spread": .01, "volume_24h": 10},
        {"ticker": "KXETH-HOURLY", "asset": "ETH", "market_type": "threshold", "seconds_to_close": 1800,
         "yes_ask": .96, "no_ask": .05, "spread": .20, "volume_24h": 5},
    ], "counts": {}}
    bot.update_runtime({"enable_threshold_markets": False}, "APPLY LIVE SETTINGS")
    bot._discover_markets()
    assert {row["ticker"] for row in bot.tracked_markets} >= {"KXETH15M", "KXETH-HOURLY"}


def test_price_only_buys_only_above_90_cents(tmp_path):
    bot = price_bot(tmp_path)
    rt = bot.runtime()
    assert rt["price_contracts"] == "max"
    assert rt["enable_threshold_markets"] is True
    assert (rt["max_open_positions"], rt["exit_before_close_seconds"]) == (9, 20)
    bot.update_runtime({"enable_threshold_markets": False}, "APPLY LIVE SETTINGS")
    assert bot.runtime()["enable_threshold_markets"] is True
    bot.update_runtime({"price_sell_min": .32, "price_buy_max": .30}, "APPLY LIVE SETTINGS")
    seed_range(bot, "KXBTC-LOW", low=.91, high=.97)
    bot.k.top_of_book.return_value = book(ask=.92, bid=.91, bid_high=.97)
    bot._refresh_candidates_and_maybe_enter(allow_entries=False)
    yes = next(d for d in bot.latest_decisions if d["side"] == "yes")
    assert yes["action"] == "buy"
    assert yes["ask"] == .92
    assert "above 90¢" in yes["reason"]

    bot.k.top_of_book.return_value = book(ask=.88, bid=.87, bid_high=.96)
    bot._refresh_candidates_and_maybe_enter(allow_entries=False)
    yes = next(d for d in bot.latest_decisions if d["side"] == "yes")
    assert yes["action"] == "wait"
    assert "90¢" in yes["reason"]

    bot.k.top_of_book.return_value = book(ask=.90, bid=.89, bid_high=.96)
    bot._refresh_candidates_and_maybe_enter(allow_entries=False)
    yes = next(d for d in bot.latest_decisions if d["side"] == "yes")
    assert yes["action"] == "wait"
    assert "90¢" in yes["reason"]


def test_price_only_buys_and_cashes_out_different_markets_together(tmp_path):
    bot = price_bot(tmp_path)
    bot.entries_enabled = True
    eth = {**market(), "ticker": "KXETH-LOW", "event_ticker": "KXETH-EVENT", "asset": "ETH"}
    seed_range(bot, "KXETH-LOW", low=.91, high=.97)
    bot.tracked_markets = [market(), eth]
    bot.k.buy_outcome.side_effect = lambda ticker, side, qty, price: {
        "fill_count": 1, "average_fill_price": price, "order_id": ticker,
    }
    bot._refresh_candidates_and_maybe_enter(allow_entries=True)
    assert {p["ticker"] for p in bot._open_positions()} == {"KXBTC-LOW", "KXETH-LOW"}
    submitted = [row["message"] for row in bot.journal(20)]
    assert any("Submitting KXBTC-LOW" in message for message in submitted)
    assert any("Submitting KXETH-LOW" in message for message in submitted)

    bot.k.get_market.return_value = {"status": "active", "close_time": "2099-01-01T00:00:00Z"}
    bot.k.close_time.return_value = "2099-01-01T00:00:00Z"
    bot.k.get_positions.return_value = []
    bot.k.top_of_book.return_value = book(ask=.99, bid=.98)
    bot.k.sell_outcome.return_value = {"fill_count": 1, "average_fill_price": .98, "order_id": "SELL"}
    bot._monitor_positions()
    assert bot._open_positions() == []
    cashed = [row["message"] for row in bot.journal(20)]
    assert any("Cashing out KXBTC-LOW" in message for message in cashed)
    assert any("Cashing out KXETH-LOW" in message for message in cashed)


def test_price_only_buys_a_peak_and_a_wide_book_above_90_cents(tmp_path):
    bot = price_bot(tmp_path)
    bot.k.top_of_book.return_value = book(ask=.97, bid=.90, bid_high=.97)
    bot._refresh_candidates_and_maybe_enter(allow_entries=False)
    yes = next(d for d in bot.latest_decisions if d["side"] == "yes")
    assert yes["action"] == "buy"
    assert yes["ask"] == .97


def test_price_only_sells_immediately_below_five_cents(tmp_path):
    bot = price_bot(tmp_path)
    bot.entries_enabled = True
    bot._refresh_candidates_and_maybe_enter(allow_entries=True)
    position = bot._open_positions()[0]
    bot.k.get_market.return_value = {"status": "active", "close_time": "2099-01-01T00:00:00Z"}
    bot.k.close_time.return_value = "2099-01-01T00:00:00Z"
    bot.k.sell_outcome.return_value = {"fill_count": 7, "average_fill_price": .04, "order_id": "FAIL"}
    bot.k.top_of_book.return_value = book(ask=.82, bid=.80)
    bot._monitor_position(position)
    bot.k.sell_outcome.assert_not_called()

    bot.k.top_of_book.return_value = book(ask=.05, bid=.04)
    bot._monitor_position(position)
    bot.k.sell_outcome.assert_called_once()
    assert bot._open_positions() == []
    closed = next(p for p in bot.positions() if p["id"] == position["id"])
    assert closed["exit_reason"] == "failed_below_5c"


def test_price_only_keeps_last_update_in_fast_burst(tmp_path):
    from unittest.mock import patch
    bot = price_bot(tmp_path)
    bot.running = bot.entries_enabled = True
    bot.engine.market_stream.snapshot = Mock(return_value=book())
    with patch('crypto_edge.autobot.time.monotonic', return_value=100):
        bot._on_market_update('KXBTC-LOW')
    bot._pending_tickers.clear()  # First update was already consumed by a scan.
    bot.engine.market_stream.snapshot.return_value = book(ask=.40)
    with patch('crypto_edge.autobot.time.monotonic', return_value=100.05):
        bot._on_market_update('KXBTC-LOW')
    assert 'KXBTC-LOW' in bot._pending_tickers


def test_price_only_quiet_market_refreshed_during_busy_market_scan(tmp_path):
    bot = price_bot(tmp_path)
    bot.latest_analyses['KXBTC-LOW'] = {'created_ts': time.time()-20}
    bot._refresh_candidates_and_maybe_enter(allow_entries=False, selected_tickers=['OTHER'])
    assert time.time()-bot.latest_analyses['KXBTC-LOW']['created_ts'] < 1
    assert len(bot.latest_decisions) == 2
    bot.k.buy_outcome.assert_not_called()


def test_price_only_schedules_refresh_without_new_quote(tmp_path):
    bot = price_bot(tmp_path)
    bot._fast_stream_enabled = True
    bot._fast_initial_scan_due = False
    bot.entries_enabled = True
    bot.next_discovery_ts = time.time()+60
    bot._refresh_candidates_and_maybe_enter = Mock()
    bot._scan_cycle()
    bot._refresh_candidates_and_maybe_enter.assert_called_once_with(selected_tickers=None)
    assert 0 < bot.next_candidate_ts-time.time() <= 1
