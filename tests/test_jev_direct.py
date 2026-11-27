from unittest.mock import Mock
import pytest
from test_active_candidates import make_bot
from test_net_profit import fast_analysis


def direct(tmp_path):
    bot = make_bot(tmp_path)
    bot.update_runtime({'profit_mode': 'jev_direct'}, 'APPLY LIVE SETTINGS')
    return bot


def test_direct_paces_paid_calls_and_preserves_limits(tmp_path):
    bot = direct(tmp_path)
    rt = bot.update_runtime({'max_open_positions': 9, 'jev_min_call_interval_seconds': 10, 'jev_max_cost_day': 2.0, 'jev_max_calls_hour': 7, 'jev_max_calls_day': 45, 'jev_min_market_interval_seconds': 25}, 'APPLY LIVE SETTINGS')
    assert rt['max_open_positions'] == 1
    assert rt['max_trade_fraction'] == .20
    assert rt['jev_max_cost_day'] == 2.0
    assert rt['jev_max_calls_hour'] == 7
    assert rt['jev_max_calls_day'] == 45
    assert rt['jev_min_market_interval_seconds'] == 25
    assert bot._fast_stream_enabled
    assert bot._reserve_jev_call('ONE') is not None
    assert bot._reserve_jev_call('TWO') is None


def test_direct_wait_does_not_buy(tmp_path):
    bot = direct(tmp_path)
    a = fast_analysis()
    a['state_digest']['scalp_action'] = 'wait'
    assert bot._candidate_from_analysis(a) is None


def test_direct_does_not_model_while_position_open(tmp_path):
    bot = direct(tmp_path)
    bot.tracked_markets = [{'ticker': 'TEST'}]
    bot._open_positions = lambda: [{'ticker': 'TEST'}]
    bot._analysis_with_cache = Mock(side_effect=AssertionError('unnecessary model call'))
    bot._entry_budget = lambda: 1
    bot._refresh_candidates_and_maybe_enter(allow_entries=False)
    bot._analysis_with_cache.assert_not_called()


def test_direct_pauses_on_ambiguous_order_error(tmp_path):
    bot = direct(tmp_path)
    bot.entries_enabled = True
    candidate = bot._candidate_from_analysis(fast_analysis())
    assert candidate is not None
    bot._enter_locked = Mock(side_effect=TimeoutError('exchange response lost'))
    with pytest.raises(TimeoutError):
        bot._enter(candidate)
    assert not bot.entries_enabled
    assert bot.journal(1)[0]['kind'] == 'entry_error'


def test_direct_loss_stop(tmp_path):
    bot = direct(tmp_path)
    bot.allocated_capital = lambda: 15
    bot._session_net_since_reset = lambda: -1.5
    bot.kill = Mock()
    bot._check_kill_conditions()
    bot.kill.assert_called_once()
    bot.kill.reset_mock()
    bot.update_runtime({"pot_kill_pct": .20}, "APPLY LIVE SETTINGS")
    bot._state_set("killed", "0")
    bot._check_kill_conditions()
    bot.kill.assert_not_called()


def test_direct_allows_unlimited_api_limits(tmp_path):
    bot = direct(tmp_path)
    settings = dict(jev_max_cost_day=0, jev_max_calls_hour=0, jev_max_calls_day=0,
                    jev_min_call_interval_seconds=0, jev_min_market_interval_seconds=0)
    rt = bot.update_runtime(settings, 'APPLY LIVE SETTINGS')
    assert all(rt[k] == v for k, v in settings.items())
    assert bot._reserve_jev_call('ONE') is not None
    assert bot._reserve_jev_call('ONE') is not None


def test_direct_keeps_events_deferred_by_global_spacing(tmp_path):
    from unittest.mock import patch
    bot = direct(tmp_path)
    bot.update_runtime({'jev_min_call_interval_seconds':10, 'jev_min_market_interval_seconds':30}, 'APPLY LIVE SETTINGS')
    rows = [{'ticker':'ONE'}, {'ticker':'TWO'}]
    bot.tracked_markets = rows
    with patch('crypto_edge.autobot.now_ts', return_value=100):
        assert bot._direct_ready_rows(rows, {'ONE':95}) == []
    assert bot._direct_deferred == {'ONE':125, 'TWO':110}
    with patch('crypto_edge.autobot.now_ts', return_value=110):
        assert bot._direct_ready_rows(rows, {'ONE':95}) == [{'ticker':'TWO'}]
    assert 'TWO' not in bot._direct_deferred


def test_direct_keeps_unselected_startup_markets(tmp_path):
    from unittest.mock import patch
    bot = direct(tmp_path)
    rows = [{'ticker':'ONE'}, {'ticker':'TWO'}]
    bot.tracked_markets = rows
    with patch('crypto_edge.autobot.now_ts', return_value=100):
        assert bot._direct_ready_rows(rows, {}) == rows[:1]
    assert 'TWO' in bot._direct_deferred


def test_negative_wait_explains_value_not_only_pacing(tmp_path):
    bot = direct(tmp_path)
    a = fast_analysis()
    a['state_digest'].update(scalp_action='wait', yes_swing_probability=.2, no_swing_probability=.2)
    a['model_deferred'] = 'Paid Jev call deferred by call limits or refresh pacing'
    assert bot._candidate_from_analysis(a) is None
    rows = bot._decision_rows({a['ticker']:a}, [])
    assert rows
    assert all('EV' in row['reason'] and 'not BUY' in row['reason'] for row in rows)


def test_direct_tracks_hourly_ladder_when_enabled(tmp_path):
    from test_multi_asset import _DiscoveryEngine
    bot = direct(tmp_path)
    common = dict(asset='BTC', seconds_to_close=600, yes_ask=.5, no_ask=.51,
                  spread=.01, volume_24h=100)
    rows = [{**common, 'ticker':'BTC-15M', 'market_type':'15m'}]
    rows += [{**common, 'ticker':f'BTC-T{i}', 'market_type':'threshold',
              'contract_terms':{'strike_type':'greater', 'threshold':84000+i*100}}
             for i in range(7)]
    bot.engine = _DiscoveryEngine(rows)
    bot.update_runtime({'enable_threshold_markets':True}, 'APPLY LIVE SETTINGS')
    bot._discover_markets()
    assert len(bot.tracked_markets) == 6
    assert len(bot.engine.streamed) == 6
    bot.update_runtime({'enable_threshold_markets':False}, 'APPLY LIVE SETTINGS')
    bot._discover_markets()
    assert [r['ticker'] for r in bot.tracked_markets] == ['BTC-15M']


def test_decisions_include_event_and_strike(tmp_path):
    bot = direct(tmp_path)
    a = fast_analysis()
    a.update(title='BTC price today at 8pm EDT', subtitle='$84,300 or above',
             contract_terms={'strike_type':'greater','threshold':84299.99})
    c = bot._candidate_from_analysis(a)
    rows = bot._decision_rows({a['ticker']:a}, [c] if c else [])
    assert rows[0]['title'] == a['title']
    assert rows[0]['subtitle'] == a['subtitle']
    assert rows[0]['contract_terms'] == a['contract_terms']
