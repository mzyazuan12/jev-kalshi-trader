from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import patch
import time
import numpy as np
import pytest

from crypto_edge.contracts import contract_terms, yes_payoff
from crypto_edge.forecaster import forecast_settlement_ensemble
from crypto_edge.jev import JevCrypto
from test_active_candidates import make_bot, analysis


def test_range_contract_is_not_an_above_contract():
    terms = contract_terms({'strike_type': 'between', 'floor_strike': 2695, 'cap_strike': 2699.99})
    values = np.array([2694, 2695, 2697, 2699.99, 2700, 2710])
    assert yes_payoff(values, **terms).tolist() == [False, True, True, True, False, False]


@pytest.mark.parametrize('kind, expected', [('greater', [False, False, True]), ('greater_or_equal', [False, True, True]), ('less', [True, False, False]), ('less_or_equal', [True, True, False])])
def test_exact_strike_direction(kind, expected):
    assert yes_payoff(np.array([99, 100, 101]), 100, kind).tolist() == expected


@pytest.mark.parametrize('market', [{}, {'strike_type': 'custom'}, {'strike_type': 'between', 'floor_strike': 100}, {'strike_type': 'between', 'floor_strike': 100, 'cap_strike': 90}])
def test_unsupported_contract_fails_closed(market):
    with pytest.raises((ValueError, KeyError)):
        contract_terms(market)


def test_simulation_counts_only_range_payoffs():
    args = dict(timestamps=np.arange(1000, 1200, dtype=float), prices=np.full(200, 2710.), threshold=2695., expiry_epoch=1300., now_epoch=1200., seed=7, paths=4000)
    above = forecast_settlement_ensemble(**args)
    between = forecast_settlement_ensemble(**args, strike_type='between', cap_strike=2699.99)
    assert above.p_above > .99
    assert between.p_above < .01
    assert above.p50 == between.p50


class ModelEngine:
    k = None
    def __init__(self):
        self.calls = []
        self.jev = SimpleNamespace(analyze=self.call)
    def call(self, state):
        self.calls.append(state)
        return {'p_above': .65, 'id': 'new'}
    def analyze(self, ticker, **kwargs):
        a = analysis()
        a.update(ticker=ticker, created_ts=time.time(), model_state={'contract_terms': {'strike_type':'between'}}, jev=kwargs.get('jev_override'))
        a['price']['latest'] = 84000.
        a['market'].update(quote_source='kalshi_ws_orderbook', book_consistent=True,
                           market_stream_connected=True, quote_event_age_ms=4)
        return a


def test_expired_jev_is_requeried_even_if_spot_did_not_move(tmp_path):
    bot = make_bot(tmp_path)
    bot.engine = ModelEngine()
    bot._analysis_with_cache('TEST')
    assert len(bot.engine.calls) == 1
    bot._analysis_with_cache('TEST')
    assert len(bot.engine.calls) == 1
    with bot._connect() as con:
        con.execute('UPDATE model_cache SET created_ts=?', (time.time()-61,))
    bot._analysis_with_cache('TEST')
    assert len(bot.engine.calls) == 2
    policy = bot.engine.calls[-1]['swing_contract']
    assert policy['target_move_probability_points'] == bot.runtime()['swing_target_move']
    assert policy['horizon_seconds'] == bot.runtime()['swing_max_hold_seconds']


def test_policy_change_invalidates_jev(tmp_path):
    bot = make_bot(tmp_path)
    bot.engine = ModelEngine()
    bot._analysis_with_cache('TEST')
    bot.update_runtime({'swing_target_move': .18}, 'APPLY LIVE SETTINGS')
    bot._analysis_with_cache('TEST')
    assert len(bot.engine.calls) == 2
    assert bot.engine.calls[-1]['swing_contract']['target_move_probability_points'] == .18


def test_legacy_wrong_contract_cache_never_reused(tmp_path):
    bot = make_bot(tmp_path)
    bot.engine = ModelEngine()
    a = bot.engine.analyze('TEST')
    a['jev'] = {'p_above': .99}
    bot._cache_put('TEST', a)
    bot._analysis_with_cache('TEST')
    assert len(bot.engine.calls) == 1


def test_max_mode_requires_jev(tmp_path):
    bot = make_bot(tmp_path)
    bot.update_runtime({'profit_mode': 'max_net'}, 'APPLY LIVE SETTINGS')
    assert bot._candidate_from_analysis(analysis()) is None


def test_missing_bid_blocks_entry(tmp_path):
    bot = make_bot(tmp_path)
    a = analysis()
    a['market']['yes_bid'] = None
    assert bot._candidate_from_analysis(a) is None


def test_paused_bot_cannot_enter_even_with_candidate(tmp_path):
    bot = make_bot(tmp_path)
    assert not bot._enter(bot._candidate_from_analysis(analysis()))


def test_nan_cash_limit_is_rejected_without_writing(tmp_path):
    bot = make_bot(tmp_path)
    original = bot.runtime()['allocation_value']
    with pytest.raises(ValueError):
        bot.update_runtime({'allocation_value': float('nan')}, 'APPLY LIVE SETTINGS')
    assert bot.runtime()['allocation_value'] == original


def test_jev_questions_use_runtime_policy_and_real_payoff():
    captured = {}
    def post(*args, **kwargs):
        captured.update(kwargs['json'])
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: {'answers': {k:{'noul':.6} for k in ('settles_above','yes_swing_wins','no_swing_wins')}})
    from crypto_edge.config import SETTINGS
    client = JevCrypto(replace(SETTINGS, openrouter_api_key='test'))
    with patch('crypto_edge.jev.requests.post', post):
        result = client.analyze({'swing_contract': {'target_move_probability_points': .12}})
    assert 'BOTH bounds' in captured['questions']['settles_above']['instructions']
    assert '8 percentage points' not in captured['questions']['yes_swing_wins']['instructions']
    assert 'swing_contract.horizon_seconds' in captured['questions']['yes_swing_wins']['instructions']
    assert captured['questions']['yes_swing_outcome']['type'] == 'choice'
    assert result['swing_outcomes']['configured']['yes']['source'] == 'binary_fallback'


def test_max_mode_ranks_affordable_net_dollars_not_probability(tmp_path):
    bot = make_bot(tmp_path)
    bot.update_runtime({'profit_mode': 'max_net', 'swing_enabled': False}, 'APPLY LIVE SETTINGS')
    bot._entry_budget = lambda: 2.0
    def forecast(ticker):
        a = analysis(model=.70 if ticker == 'CHEAP' else .95, quant=.70 if ticker == 'CHEAP' else .95,
                     jev=.70 if ticker == 'CHEAP' else .95, yes_ask=.25 if ticker == 'CHEAP' else .80,
                     yes_robust=.10 if ticker == 'CHEAP' else .12, preferred='buy_yes')
        a['ticker'] = ticker
        a['jev'] = {'p_above': a['jev_p_above']}
        return a
    bot.tracked_markets = [{'ticker':'EXPENSIVE'}, {'ticker':'CHEAP'}]
    bot._analysis_with_cache = forecast
    bot._refresh_candidates_and_maybe_enter()
    assert bot.latest_candidates[0]['ticker'] == 'CHEAP'
    assert bot.latest_candidates[0]['expected_net_usd'] > bot.latest_candidates[1]['expected_net_usd']


def test_max_mode_chooses_lower_entry_side_when_batch_net_is_better(tmp_path):
    bot = make_bot(tmp_path)
    bot.update_runtime({'profit_mode': 'max_net', 'swing_enabled': False}, 'APPLY LIVE SETTINGS')
    bot._entry_budget = lambda: 2.0
    a = analysis(
        model=.80, quant=.80, jev=.80,
        yes_ask=.75, yes_robust=.11,
        no_ask=.19, no_robust=.10,
        preferred='wait',
    )
    a['jev'] = {'p_above': .80}

    candidate = bot._candidate_from_analysis(a)

    assert candidate is not None
    assert candidate.side == 'no'
    assert candidate.ask == .19
    assert candidate.expected_net_usd > 0


def test_open_capital_is_not_subtracted_twice(tmp_path):
    bot = make_bot(tmp_path)
    bot.account_cash = lambda **kw: 3.0
    bot._open_positions = lambda: [{'entry_total': 4.0}]
    bot.pnl_summary = lambda: {'open_exposure': 4.0}
    bot.update_runtime({'allocation_value':7, 'max_trade_fraction':1}, 'APPLY LIVE SETTINGS')
    assert bot.allocated_capital() == 7
    assert bot._entry_budget() == 3


def test_winning_exit_also_has_cooldown(tmp_path):
    bot = make_bot(tmp_path)
    with bot._connect() as con:
        con.execute("""INSERT INTO positions(ticker,event_ticker,asset,side,qty,entry_price,entry_fee,entry_total,entry_ts,model_probability,quant_probability,jev_probability,robust_edge,status,exit_ts,realized_pnl) VALUES('T','E','BTC','yes',1,.5,.02,.52,?,.7,.7,.7,.1,'closed',?,.10)""", (time.time()-100, time.time()-5))
    assert bot._loss_cooldown_active('T')
    with bot._connect() as con:
        con.execute("UPDATE positions SET exit_ts=? WHERE ticker='T'", (time.time()-11,))
    assert not bot._loss_cooldown_active('T')
    with bot._connect() as con:
        con.execute("UPDATE positions SET realized_pnl=-.1 WHERE ticker='T'")
    assert bot._loss_cooldown_active('T')


def test_signal_reversal_during_revalidation_never_places_order(tmp_path):
    bot = make_bot(tmp_path)
    candidate = bot._candidate_from_analysis(analysis())
    bot.entries_enabled = True
    bot._analysis_with_cache = lambda ticker: analysis(preferred='buy_no', yes_robust=-.1, no_robust=-.1)
    assert not bot._enter(candidate)


def test_crypto_deadline_is_close_not_later_payout():
    from crypto_edge.kalshi import Kalshi
    market = {'close_time':'2026-09-27T04:00:00Z',
              'expected_expiration_time':'2026-09-27T04:05:00Z',
              'expiration_time':'2026-10-04T04:00:00Z'}
    assert Kalshi.close_time(market) == '2026-09-27T04:00:00Z'
    assert Kalshi.close_time({'expected_expiration_time': market['expected_expiration_time']}) is None


def test_restart_recovers_management_without_entries_or_rebasing(tmp_path):
    bot = make_bot(tmp_path)
    bot._open_positions = lambda: [{'entry_ts': 100.0}]
    bot._state_set('session_started_ts', 50.0)
    bot._state_set('session_baseline_allocation', 7.0)
    with patch('crypto_edge.autobot.threading.Thread') as thread:
        bot.resume_management()
        assert thread.return_value.start.call_count == 2
        assert {call.kwargs['name'] for call in thread.call_args_list} == {
            'jev-position-management', 'jev-position-monitor'
        }
    assert bot.running
    assert not bot.entries_enabled
    assert bot.session_started_ts == 50
    assert bot._state_get('session_baseline_allocation') == '7.0'


def test_empty_restart_does_not_start_bot(tmp_path):
    bot = make_bot(tmp_path)
    bot.resume_management()
    assert not bot.running
    assert not bot.entries_enabled


def fast_analysis():
    now = time.time()
    a = analysis(seconds=600, market_type='15m', preferred='buy_yes',
                 yes_swing=.90, scalp_action='buy_yes', setup=3, reliability=3)
    a['jev'] = {'p_above':.58, '_input_ts':now, '_quotes':{'yes_ask':.50, 'no_ask':.53},
                '_input_cf_snapshot_ts':now-.05, '_input_cf_source_age_seconds':.1,
                '_input_market_snapshot_ts':now-.05, '_input_quote_event_age_ms':4,
                '_swing_policy':{'horizon_seconds':60}}
    a['price'].update(exact_cf_5hz=True, cf_stream_age_seconds=.1, cf_source_age_seconds=.1,
                      cf_5hz_stream_age_seconds=.1, cf_5hz_source_age_seconds=.1, cf_stream_connected=True)
    a['market'].update(quote_source='kalshi_ws_orderbook', book_consistent=True,
                       market_stream_connected=True, quote_event_age_ms=4,
                       quote_exchange_ts_ms=int(time.time()*1000))
    return a


def fast_bot(tmp_path):
    b = make_bot(tmp_path)
    b.update_runtime({'profit_mode':'fast_swing','swing_target_move':.08,'swing_stop_move':.04,'swing_max_hold_seconds':60}, 'APPLY LIVE SETTINGS')
    return b


def test_fast_mode_uses_path_signal_not_high_settlement_score(tmp_path):
    b = fast_bot(tmp_path)
    a = fast_analysis()
    c = b._candidate_from_analysis(a)
    assert c and c.strategy == 'swing'
    a['state_digest']['yes_swing_probability'] = .20
    assert b._candidate_from_analysis(a) is None


@pytest.mark.parametrize('change', ['stale', 'wait', 'quote', 'spread', 'horizon'])
def test_fast_mode_rejects_unusable_signals(tmp_path, change):
    b = fast_bot(tmp_path)
    a = fast_analysis()
    if change == 'stale': a['jev']['_input_ts'] = time.time()-11
    if change == 'wait': a['state_digest'].update(scalp_action='wait', yes_swing_probability=.65)
    if change == 'quote': a['jev']['_quotes']['yes_ask'] = .49
    if change == 'spread': a['market']['spread'] = .03
    if change == 'horizon': a['jev']['_swing_policy']['horizon_seconds'] = 240
    assert b._candidate_from_analysis(a) is None


def test_preview_cannot_enter_even_when_live_entries_enabled(tmp_path):
    b = make_bot(tmp_path)
    b.entries_enabled = True
    b.tracked_markets = [{'ticker':'TEST'}]
    b._analysis_with_cache = lambda ticker: analysis()
    b._enter = lambda c: pytest.fail('Preview attempted an entry')
    b._refresh_candidates_and_maybe_enter(allow_entries=False)
    assert b.latest_candidates


def test_cache_records_input_time_not_response_time(tmp_path):
    b = make_bot(tmp_path)
    a = analysis()
    a['price']['latest'] = 84100
    a['jev'] = {'p_above': .6, '_input_ts': time.time()-25, '_input_reference_price':84000}
    b._cache_put('TEST', a)
    cached = b._cache_get('TEST')
    assert cached['created_ts'] == a['jev']['_input_ts']
    assert cached['reference_price'] == 84000


def test_fast_discovery_includes_liquid_short_and_threshold_markets(tmp_path):
    b = fast_bot(tmp_path)
    rows = []
    for asset in ['BTC','ETH']:
        for i, spread in enumerate([.01,.04]):
            rows.append({'ticker':f'{asset}-15M-{i}','asset':asset,'market_type':'15m',
                         'seconds_to_close':600,'yes_ask':.5,'no_ask':.51,'spread':spread})
    for asset in ['BTC','ETH']:
        rows.append({'ticker':f'{asset}-THRESHOLD','asset':asset,'market_type':'threshold',
                     'seconds_to_close':1200,'yes_ask':.5,'no_ask':.51,'spread':.01,'volume_24h':1000})
    b.engine.discover = lambda: {'markets':rows}
    b._discover_markets()
    assert {r['ticker'] for r in b.tracked_markets} == {'BTC-15M-0','ETH-15M-0','BTC-THRESHOLD','ETH-THRESHOLD'}


@pytest.mark.parametrize('bid,age,remaining,expected', [(.58,10,200,'swing_target'),(.46,10,200,'swing_stop'),(.53,60,200,'swing_timeout'),(.53,10,19,'pre_expiry_exit'),(.53,10,200,None)])
def test_fast_exits_match_forecast_barriers(bid, age, remaining, expected):
    from crypto_edge.autobot import CryptoAutoTrader
    assert CryptoAutoTrader._fast_exit_reason(bid=bid,target=.58,stop=.46,net=.05,age=age,max_hold=60,seconds_left=remaining,close_buffer=20) == expected


@pytest.mark.parametrize('mode', ['fast_swing', 'jev_direct'])
@pytest.mark.parametrize('quote,should_fill', [(.51,False),(.50,True)])
def test_fast_final_book_recheck_and_depth_cap(tmp_path, quote, should_fill, mode):
    b = fast_bot(tmp_path)
    b.update_runtime({'profit_mode': mode}, 'APPLY LIVE SETTINGS')
    a = fast_analysis()
    a['execution_mode'] = 'fast_swing'
    candidate = b._candidate_from_analysis(a)
    b.entries_enabled = True
    a["price"]["latest"] = 84000
    b._cache_put(a["ticker"], a)
    b.engine.analyze = lambda ticker, **kwargs:a
    b._risk_allows_entry = lambda c:True
    b._entry_budget = lambda:5
    b._fund_shard_for_entry = lambda *args:None
    b._position_size = lambda *args:5
    orders = []
    def buy(ticker, side, qty, ask):
        orders.append(qty)
        return {'fill_count':qty,'average_fill_price':ask,'order_id':'fast-test'}
    b.k = SimpleNamespace(exchange_index_for_market=lambda ticker:2,
        top_of_book=lambda ticker:{'yes_ask':quote,'yes_bid':.48,'yes_ask_size':8,'yes_bid_size':1,
                                   'quote_source':'kalshi_ws_orderbook','book_consistent':True,
                                   'market_stream_connected':True,'quote_event_age_ms':4},buy_outcome=buy)
    assert b._enter(candidate) == should_fill
    if should_fill:
        assert orders == [1]
        position = b.positions()[0]
        assert position['max_hold_seconds'] == 60
        assert position['swing_target_price'] == pytest.approx(.58)
        assert position['swing_stop_price'] == pytest.approx(.46)
    else:
        assert not orders


def test_fast_final_recheck_rejects_a_stale_quote(tmp_path):
    b = fast_bot(tmp_path)
    a = fast_analysis()
    candidate = b._candidate_from_analysis(a)
    b.entries_enabled = True
    b._analysis_with_cache = lambda ticker: a
    b._risk_allows_entry = lambda c: True
    b.k = SimpleNamespace(
        top_of_book=lambda ticker: {
            'yes_ask': .50, 'yes_bid': .48, 'yes_ask_size': 8, 'yes_bid_size': 8,
            'quote_source': 'kalshi_ws_orderbook', 'book_consistent': True,
            'market_stream_connected': True, 'quote_event_age_ms': 1001,
        },
    )
    assert candidate is not None
    assert b._enter(candidate) is False


def test_fast_path_entry_does_not_require_settlement_value(tmp_path):
    b = fast_bot(tmp_path)
    a = fast_analysis()
    a['model_p_above'] = .35
    a['quant_p_above'] = .32
    a['jev_p_above'] = .42
    a['yes_gate']['robust_edge'] = -.20
    a['state_digest']['setup_quality'] = 1.4
    c = b._candidate_from_analysis(a)
    assert c is not None and c.strategy == 'swing' and c.side == 'yes'
    assert c.raw_edge < 0


def test_fast_jev_wait_never_becomes_a_buy(tmp_path):
    b = fast_bot(tmp_path)
    a = fast_analysis()
    a['state_digest']['scalp_action'] = 'wait'
    assert b._candidate_from_analysis(a) is None


def test_fast_mode_optimizes_jev_barriers_after_batch_fees(tmp_path):
    b = fast_bot(tmp_path)
    b._entry_budget = lambda: 5.0
    a = fast_analysis()
    grid = [
        {'id':'quick','horizon_seconds':30,'target_move_probability_points':.06,'stop_move_probability_points':.03},
        {'id':'configured','horizon_seconds':60,'target_move_probability_points':.08,'stop_move_probability_points':.04},
        {'id':'breakout','horizon_seconds':60,'target_move_probability_points':.12,'stop_move_probability_points':.04},
    ]
    probabilities = {
        'quick': {'yes':.72,'no':.20},
        'configured': {'yes':.64,'no':.20},
        'breakout': {'yes':.58,'no':.20},
    }
    a['jev']['_swing_policy_grid'] = grid
    a['jev']['swing_probabilities'] = probabilities
    a['state_digest']['swing_probabilities'] = probabilities
    c = b._candidate_from_analysis(a)
    assert c and c.swing_policy_id == 'breakout'
    assert c.swing_target_move == pytest.approx(.12)
    assert c.swing_stop_move == pytest.approx(.04)
    assert c.swing_hold_seconds == 60


def test_fast_mode_refuses_rest_sampled_quote(tmp_path):
    b = fast_bot(tmp_path)
    a = fast_analysis()
    a['market']['quote_source'] = 'kalshi_rest_orderbook'
    assert b._candidate_from_analysis(a) is None


def test_fast_mode_refuses_proxy_reference_price(tmp_path):
    b = fast_bot(tmp_path)
    a = fast_analysis()
    a['price']['proxy'] = True
    assert b._candidate_from_analysis(a) is None


def test_fast_mode_refuses_nonstream_cf_even_when_it_is_not_a_proxy(tmp_path):
    b = fast_bot(tmp_path)
    a = fast_analysis()
    a['price']['exact_cf_live'] = False
    assert b._candidate_from_analysis(a) is None


def test_fast_mode_refuses_a_stale_state_snapshot_even_with_a_fresh_call_time(tmp_path):
    b = fast_bot(tmp_path)
    a = fast_analysis()
    a['jev']['_input_cf_snapshot_ts'] = time.time() - 2.1
    a['jev']['_input_ts'] = time.time()
    assert b._candidate_from_analysis(a) is None


def test_fast_mode_accepts_exact_live_one_second_cf_rti(tmp_path):
    b = fast_bot(tmp_path)
    a = fast_analysis()
    a['price']['exact_cf_5hz'] = False
    assert b._candidate_from_analysis(a) is not None


def test_fast_mode_uses_net_path_value_instead_of_standalone_probability_floor(tmp_path):
    b = fast_bot(tmp_path)
    b.update_runtime({'swing_min_probability':.95}, 'APPLY LIVE SETTINGS')
    a = fast_analysis()
    a['state_digest']['yes_swing_probability'] = .57
    assert b._candidate_from_analysis(a) is None
    a['state_digest']['yes_swing_probability'] = .90
    assert b._candidate_from_analysis(a) is not None


def test_outcome_distribution_prices_timeout_at_bid_not_full_stop(tmp_path):
    b = fast_bot(tmp_path)
    b._entry_budget = lambda: 5.0
    a = fast_analysis()
    outcomes = {
        'configured': {
            'yes': {'target': .75, 'stop': .10, 'timeout': .15, 'source': 'jev_choice_distribution'},
            'no': {'target': .10, 'stop': .70, 'timeout': .20, 'source': 'jev_choice_distribution'},
        }
    }
    a['jev']['swing_outcomes'] = outcomes
    a['state_digest']['swing_outcomes'] = outcomes
    c = b._candidate_from_analysis(a)
    assert c is not None and c.strategy == 'swing'
    policy = a['eligibility']['diagnostics'][0]['swing_policy']
    assert policy['outcome_source'] == 'jev_choice_distribution'
    assert policy['choice_target_probability'] == pytest.approx(.75)
    assert policy['timeout_probability'] == pytest.approx(.06)
    assert policy['path_ev'] > 0


def test_adaptive_mode_can_choose_settlement_when_swing_is_negative(tmp_path):
    b = make_bot(tmp_path)
    b.update_runtime({'profit_mode': 'adaptive'}, 'APPLY LIVE SETTINGS')
    a = analysis(seconds=600, market_type='15m', yes_robust=.12,
                 preferred='buy_yes', yes_swing=.20, scalp_action='wait',
                 setup=3, reliability=3)
    now = time.time()
    a['jev'] = {
        'p_above': .65, '_input_ts': now, '_quotes': {'yes_ask': .50, 'no_ask': .53},
        '_input_cf_snapshot_ts': now - .05, '_input_cf_source_age_seconds': .1,
        '_input_market_snapshot_ts': now - .05, '_input_quote_event_age_ms': 4,
    }
    a['market'].update(quote_source='kalshi_ws_orderbook', book_consistent=True,
                       quote_event_age_ms=4, quote_exchange_ts_ms=int(time.time()*1000))
    c = b._candidate_from_analysis(a)
    assert c is not None
    assert c.strategy == 'settlement'
    assert c.side == 'yes'


def test_decision_stack_publishes_buy_and_wait_rows(tmp_path):
    b = make_bot(tmp_path)
    a = analysis(seconds=600, market_type='15m', yes_robust=.12, preferred='buy_yes')
    b.tracked_markets = [{'ticker': a['ticker']}]
    b._analysis_with_cache = lambda ticker: a
    b._refresh_candidates_and_maybe_enter(allow_entries=False)
    assert any(row['action'] == 'buy' for row in b.latest_decisions)
    assert any(row['action'] == 'wait' and row['reason'] for row in b.latest_decisions)


def test_position_checks_run_in_parallel(tmp_path):
    import threading
    bot = make_bot(tmp_path)
    barrier = threading.Barrier(3)
    checked = []
    bot._open_positions = lambda: [{'id': i} for i in range(3)]
    def check(p):
        barrier.wait(timeout=2)
        checked.append(p['id'])
    bot._monitor_position = check
    bot._update_high_water = lambda: None
    bot._monitor_positions()
    assert sorted(checked) == [0, 1, 2]


def test_unrelated_reduce_only_exits_are_not_globally_serialized(tmp_path):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    bot = make_bot(tmp_path)
    with bot._connect() as con:
        ids = []
        for ticker in ('FIRST', 'SECOND'):
            ids.append(con.execute(
                """INSERT INTO positions(
                    ticker,event_ticker,asset,side,qty,entry_price,entry_fee,entry_total,entry_ts,
                    model_probability,quant_probability,jev_probability,robust_edge,status
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,'open')""",
                (ticker, ticker + '-E', 'BTC', 'yes', 1, .40, .01, .41, time.time(), .7, .7, .7, .1),
            ).lastrowid)
    barrier = threading.Barrier(2)
    calls = []

    def sell(ticker, side, qty, bid):
        calls.append(ticker)
        barrier.wait(timeout=2)
        return {'fill_count': qty, 'average_fill_price': bid, 'order_id': ticker + '-EXIT'}

    bot.k = SimpleNamespace(sell_outcome=sell)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda pid: bot._exit_position(pid, .50, 'test_parallel'), ids))

    assert results == [True, True]
    assert set(calls) == {'FIRST', 'SECOND'}


def test_duplicate_exit_attempts_submit_only_one_order(tmp_path):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    bot = make_bot(tmp_path)
    with bot._connect() as con:
        pid = con.execute(
            """INSERT INTO positions(
                ticker,event_ticker,asset,side,qty,entry_price,entry_fee,entry_total,entry_ts,
                model_probability,quant_probability,jev_probability,robust_edge,status
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,'open')""",
            ('ONE', 'ONE-E', 'BTC', 'yes', 1, .40, .01, .41, time.time(), .7, .7, .7, .1),
        ).lastrowid
    entered = threading.Event()
    release = threading.Event()
    calls = []

    def sell(ticker, side, qty, bid):
        calls.append(ticker)
        entered.set()
        assert release.wait(2)
        return {'fill_count': qty, 'average_fill_price': bid, 'order_id': 'ONLY-EXIT'}

    bot.k = SimpleNamespace(sell_outcome=sell)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(bot._exit_position, pid, .50, 'first')
        assert entered.wait(2)
        second = pool.submit(bot._exit_position, pid, .50, 'second')
        release.set()
        assert first.result(timeout=2) is True
        assert second.result(timeout=2) is False
    assert calls == ['ONE']
