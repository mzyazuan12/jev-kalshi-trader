from dataclasses import replace
from types import SimpleNamespace
from concurrent.futures import ThreadPoolExecutor
import threading
import time
import numpy as np
import pytest

from crypto_edge.autobot import CryptoAutoTrader
from crypto_edge.config import SETTINGS
from crypto_edge.features import compact_features
from crypto_edge.kalshi_market_stream import KalshiMarketStream
from test_net_profit import ModelEngine, fast_analysis
from test_active_candidates import make_bot


def test_ready_signal_is_handled_before_slow_market_finishes(tmp_path):
    b = make_bot(tmp_path)
    b.update_runtime({'profit_mode': 'fast_swing'}, 'APPLY LIVE SETTINGS')
    b.tracked_markets = [{'ticker': 'SLOW'}, {'ticker': 'FAST'}]
    entered = threading.Event()
    b._entry_budget = lambda: 5
    def analyze(ticker):
        if ticker == 'SLOW':
            assert entered.wait(2), 'batch barrier held a ready signal'
        a = fast_analysis()
        a['ticker'] = ticker
        return a
    b._analysis_with_cache = analyze
    b._risk_allows_entry = lambda c: True
    b._enter = lambda c: entered.set() or True
    b.entries_enabled = True
    b._refresh_candidates_and_maybe_enter()
    assert entered.is_set()
    assert b.pipeline_stats['completed'] == 2


def test_fast_ranking_prefers_higher_modeled_profit_velocity(tmp_path):
    b = make_bot(tmp_path)
    b.update_runtime({'profit_mode': 'fast_swing'}, 'APPLY LIVE SETTINGS')
    fast = b._candidate_from_analysis(fast_analysis())
    slow = b._candidate_from_analysis(fast_analysis())
    assert fast is not None and slow is not None
    fast.ticker = 'FAST'
    slow.ticker = 'SLOW'
    fast.swing_hold_seconds = 30
    slow.swing_hold_seconds = 60
    fast.expected_net_usd = .15
    slow.expected_net_usd = .20
    b._set_candidate_velocity(fast)
    b._set_candidate_velocity(slow)

    ranked = sorted([slow, fast], key=b._fast_rank_key, reverse=True)

    assert ranked[0].ticker == 'FAST'
    assert fast.expected_net_per_minute > slow.expected_net_per_minute


def test_fast_exit_can_lock_a_retracing_profit_before_target():
    reason = CryptoAutoTrader._fast_exit_reason(
        bid=.54, target=.58, stop=.46, net=.04, age=12, max_hold=60,
        seconds_left=200, close_buffer=20, trailing_active=True, trailing_floor=.05,
    )
    assert reason == 'trailing_profit_lock'


def test_read_only_scan_never_enters(tmp_path):
    b = make_bot(tmp_path)
    b.update_runtime({'profit_mode': 'fast_swing'}, 'APPLY LIVE SETTINGS')
    b.entries_enabled = True
    b.tracked_markets = [{'ticker': 'FAST'}]
    b._analysis_with_cache = lambda ticker: fast_analysis()
    b._enter = lambda c: pytest.fail('read-only scan attempted an entry')
    b._refresh_candidates_and_maybe_enter(allow_entries=False)


def test_model_capacity_is_acquired_before_input_preparation(tmp_path):
    b = CryptoAutoTrader(engine=SimpleNamespace(k=None), settings=replace(SETTINGS, db_path=str(tmp_path/'b.db'), jev_parallelism=1))
    calls = []
    b._prepare_analysis = lambda ticker: calls.append(ticker)
    b._jev_semaphore.acquire()
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(b._analysis_with_cache, 'TEST')
        time.sleep(.03)
        assert calls == []
        b._jev_semaphore.release()
        future.result(timeout=1)
    assert calls == ['TEST']


def test_fast_cache_refreshes_before_two_second_execution_expiry(tmp_path):
    b = make_bot(tmp_path)
    b.update_runtime({'profit_mode': 'fast_swing'}, 'APPLY LIVE SETTINGS')
    b.engine = ModelEngine()
    b._entry_budget = lambda: 5.0
    b._analysis_with_cache('TEST')
    with b._connect() as con:
        con.execute('UPDATE model_cache SET created_ts=?', (time.time()-1.2,))
    b._analysis_with_cache('TEST')
    assert len(b.engine.calls) == 2


def test_execution_without_cached_signal_never_calls_model(tmp_path):
    b = make_bot(tmp_path)
    b.entries_enabled = True
    b._analysis_with_cache = lambda ticker: pytest.fail('model call in execution')
    a = fast_analysis()
    c = b._candidate_from_analysis(a)
    assert c is not None
    assert b._enter(c) is False


def test_time_windows_do_not_confuse_five_hz_with_seconds():
    t = np.arange(1000, 1060.2, .2)
    p = 100 + (t-1000)*.01
    f = compact_features(t, p, 100)
    assert 14.5 < f['coverage_15s'] <= 15
    assert f['range_15s_bps'] < f['range_60s_bps']
    assert f['range_position_15s'] == pytest.approx(1)


def test_quote_features_exclude_old_ticks_and_keep_both_sides():
    stream = KalshiMarketStream(SimpleNamespace())
    now = time.time()
    stream._quote_history['TEST'].extend([
        {'t':now-400,'yes_bid':.9,'yes_ask':.91,'no_bid':.09,'no_ask':.1},
        {'t':now-10,'yes_bid':.4,'yes_ask':.41,'no_bid':.59,'no_ask':.6},
        {'t':now-1,'yes_bid':.45,'yes_ask':.46,'no_bid':.54,'no_ask':.55}])
    f = stream.quote_features('TEST')
    assert f['kalshi_yes_15s_bid_high'] == .45
    assert f['kalshi_yes_15s_rebound'] == pytest.approx(.05)
    assert f['kalshi_no_15s_bid_change'] == pytest.approx(-.05)
    stream.set_markets(['TEST'])
    assert stream.quote_features('TEST') == {}


def test_exit_slippage_reserve_can_veto_a_marginal_swing(tmp_path):
    b = make_bot(tmp_path)
    b.update_runtime({'profit_mode':'fast_swing'}, 'APPLY LIVE SETTINGS')
    a = fast_analysis()
    assert b._candidate_from_analysis(a) is not None
    b.settings = replace(b.settings, swing_slippage_reserve=.10)
    assert b._candidate_from_analysis(fast_analysis()) is None


def test_fast_sizing_delay_cannot_submit_expired_signal(tmp_path):
    from unittest.mock import patch
    from test_net_profit import fast_bot
    b = fast_bot(tmp_path)
    a = fast_analysis()
    a['price']['latest'] = 84000
    b._cache_put(a['ticker'], a)
    b.engine.analyze = lambda ticker, **kwargs: a
    b.entries_enabled = True
    b._entry_budget = lambda:5
    def slow_sizing(*args):
        clock[0] = now+3
        return 1
    b._position_size = slow_sizing
    b._risk_allows_entry = lambda c:True
    now = a['jev']['_input_ts']
    clock = [now]
    b._fund_shard_for_entry = lambda *args:pytest.fail('fast order waited for funding')
    b.k = SimpleNamespace(exchange_index_for_market=lambda t:2,
        top_of_book=lambda t:{'yes_ask':.50,'yes_bid':.48,'yes_ask_size':8,'yes_bid_size':8,
                             'quote_source':'kalshi_ws_orderbook','book_consistent':True,
                             'market_stream_connected':True,'quote_event_age_ms':4},
        buy_outcome=lambda *args:pytest.fail('expired signal submitted'))
    with patch('crypto_edge.autobot.now_ts', side_effect=lambda:clock[0]):
        assert b._enter(b._candidate_from_analysis(a)) is False
