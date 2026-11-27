from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from crypto_edge.autobot import CryptoAutoTrader
from crypto_edge.config import SETTINGS
from test_active_candidates import analysis
from test_net_profit import ModelEngine


def bot(tmp_path, **settings):
    return CryptoAutoTrader(engine=SimpleNamespace(k=None), settings=replace(
        SETTINGS, db_path=str(tmp_path/'cost.db'), jev_max_calls_hour=0,
        jev_max_calls_day=0, **settings))


def test_parallel_workers_cannot_exceed_global_spacing(tmp_path):
    b = bot(tmp_path)
    with ThreadPoolExecutor(max_workers=8) as pool:
        ids = list(pool.map(b._reserve_jev_call, [str(i) for i in range(8)]))
    assert sum(i is not None for i in ids) == 1
    assert b._jev_budget()['calls_hour'] == 1


def test_market_spacing_survives_other_market_call(tmp_path):
    b = bot(tmp_path)
    with patch('crypto_edge.autobot.now_ts', return_value=2000000000):
        assert b._reserve_jev_call('A') is not None
    with patch('crypto_edge.autobot.now_ts', return_value=2000000011):
        assert b._reserve_jev_call('A') is None
        assert b._reserve_jev_call('B') is not None
    with patch('crypto_edge.autobot.now_ts', return_value=2000000031):
        assert b._reserve_jev_call('A') is not None


def test_unconfirmed_requests_keep_budget_after_restart(tmp_path):
    b = bot(tmp_path, jev_min_call_interval_seconds=0, jev_min_market_interval_seconds=0)
    reserve = 32768 / 1e6 * b.settings.jev_est_cost_per_million_input
    b.update_runtime({'jev_max_cost_day': reserve * 1.1}, 'APPLY LIVE SETTINGS')
    token = b._reserve_jev_call('A')
    assert token is not None
    b._release_jev_call(token)
    assert b._reserve_jev_call('B') is None
    start = b._state_get('cost_controls_started_ts')
    restarted = bot(tmp_path)
    assert restarted._state_get('cost_controls_started_ts') == start
    assert restarted._reserve_jev_call('B') is None
    assert restarted._jev_budget()['unconfirmed_calls_24h'] == 1


def test_provider_cost_replaces_reservation_without_double_counting(tmp_path):
    b = bot(tmp_path)
    token = b._reserve_jev_call('A')
    b._record_jev_call('A', {'usage':{'input_tokens':1000,'cost':.0001}}, token)
    b._release_jev_call(token)
    budget = b._jev_budget()
    assert budget['calls_hour'] == 1
    assert budget['cost_24h'] == pytest.approx(.0001)
    assert budget['unconfirmed_calls_24h'] == 0


def test_explicit_zero_provider_cost_is_not_replaced_with_estimate(tmp_path):
    b = bot(tmp_path)
    token = b._reserve_jev_call('A')
    b._record_jev_call('A', {'usage':{'input_tokens':1000,'cost':0}}, token)
    assert b._jev_budget()['cost_24h'] == 0


def test_failed_calls_still_count_toward_call_limit(tmp_path):
    b = bot(tmp_path, jev_min_call_interval_seconds=0, jev_min_market_interval_seconds=0)
    b.update_runtime({'jev_max_calls_hour':1}, 'APPLY LIVE SETTINGS')
    token = b._reserve_jev_call('A')
    b._release_jev_call(token)
    assert b._reserve_jev_call('B') is None


def test_held_contract_needs_no_paid_refresh(tmp_path):
    b = bot(tmp_path)
    b.engine = ModelEngine()
    b._has_open_ticker = lambda ticker:True
    result = b._analysis_with_cache('A')
    assert 'Already holding' in result['model_deferred']
    assert b.engine.calls == []


def test_paid_screen_value_survives_model_refresh_for_next_scan_priority(tmp_path):
    b = bot(tmp_path)
    b.engine = ModelEngine()
    b._paid_analysis_blocker = lambda ticker, a: a.update(paid_evaluation_value=.37) or None
    result = b._analysis_with_cache('A')
    assert result['paid_evaluation_value'] == pytest.approx(.37)
    assert len(b.engine.calls) == 1


def test_deferred_model_is_never_an_entry_signal(tmp_path):
    b = bot(tmp_path)
    a = analysis(seconds=600, yes_robust=.20, preferred='buy_yes')
    a['model_deferred'] = 'paid evaluation deferred'
    assert b._candidate_from_analysis(a) is None


def test_prefilter_rejects_wide_book_before_paid_call(tmp_path):
    b = bot(tmp_path)
    b.engine = ModelEngine()
    original = b.engine.analyze
    def wide(ticker, **kwargs):
        a = original(ticker, **kwargs)
        a['market'].update(yes_bid=.1, yes_ask=.5, no_bid=.1, no_ask=.6)
        return a
    b.engine.analyze = wide
    b._entry_budget = lambda:5
    result = b._analysis_with_cache('A')
    assert 'spread' in result['model_deferred']
    assert b.engine.calls == []
