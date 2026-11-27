from types import SimpleNamespace
from unittest.mock import Mock
import copy
import time

import pytest
from crypto_edge.jev_scout import scout_sides, execution_costs
from test_jev_direct import direct
from test_price_only import book


def inputs():
    features = {f'kalshi_{side}_{key}': value for side in ('yes', 'no') for key, value in
                [('60s_coverage', 55), ('60s_bid_high', .7), ('15s_rebound', .03), ('15s_bid_change', .01)]}
    ref = dict(cf_stream_connected=True, cf_stream_age_seconds=.1, cf_source_age_seconds=.2)
    args = dict(budget=5, max_qty=10, fee_coeff=.07, slippage=.005,
                min_ask=.05, max_ask=.92, seconds_left=600, min_seconds=90)
    return book(ask=.4, bid=.39), features, ref, args


def test_scout_reports_costs_without_claiming_expected_return():
    b,f,r,args = inputs()
    yes = scout_sides(b,f,r,**args)[0]
    assert not yes['blockers']
    assert yes['score'] > 0
    assert yes['economics']['stop_net_per_contract'] < -.04
    assert yes['economics']['timeout_net_per_contract'] < 0
    assert yes['economics']['target_net_per_contract'] < .08
    assert 'probability' not in yes


@pytest.mark.parametrize('failure', ['stale_book','stale_ref','disconnected','falling','history','depth','cash','expiry','nan'])
def test_scout_fails_closed(failure):
    b,f,r,args = inputs()
    if failure == 'stale_book': b['quote_event_age_ms'] = 1001
    if failure == 'stale_ref': r['cf_source_age_seconds'] = 3
    if failure == 'disconnected': b['market_stream_connected'] = False
    if failure == 'falling': f['kalshi_yes_15s_bid_change'] = -.01
    if failure == 'history': f['kalshi_yes_60s_coverage'] = 10
    if failure == 'depth': b['yes_bid_size'] = 0
    if failure == 'cash': args['budget'] = .1
    if failure == 'expiry': args['seconds_left'] = 30
    if failure == 'nan': b['yes_ask'] = float('nan')
    assert scout_sides(b,f,r,**args)[0]['blockers']


def test_global_shortlist_is_bounded_and_needs_no_model(tmp_path):
    bot = direct(tmp_path)
    b,f,r,args = inputs()
    bot._entry_budget = lambda: 5
    bot.engine.market_stream = SimpleNamespace(snapshot=lambda t:b, quote_features=lambda t:f)
    bot.engine.cf_stream = SimpleNamespace(meta=lambda a:r)
    rows = [dict(ticker=f'T{i}', asset='BTC',close_time='2099-01-01T00:00:00Z') for i in range(8)]
    selected = bot._scout_direct_rows(rows)
    assert len(selected) == 2
    assert len(bot.latest_scout['markets']) == 8
    assert bot.latest_scout['shortlist'] == ['T0','T1']


def test_rejected_markets_never_reach_jev(tmp_path):
    bot = direct(tmp_path)
    bot.tracked_markets = [dict(ticker='BAD',asset='BTC')]
    bot._analysis_with_cache = Mock(side_effect=AssertionError('Paid call on missing evidence'))
    bot._refresh_candidates_and_maybe_enter(allow_entries=False)
    bot._analysis_with_cache.assert_not_called()
    assert bot.latest_scout['shortlist'] == []


def test_timeout_cost_is_marked_at_executable_bid():
    costs = execution_costs({'yes_ask':.4,'yes_bid':.38}, 'yes', 2, .07, .01, .08, .04)
    assert costs['current_exit_bid'] == .38
    assert costs['timeout_net_per_contract'] < -.03


def test_verifier_receives_evidence_and_all_exit_costs(tmp_path):
    from test_net_profit import ModelEngine
    bot = direct(tmp_path)
    engine = ModelEngine()
    original = engine.analyze
    evidence = {'contract_terms':{'strike_type':'between','floor_strike':83000,'cap_strike':85000},
                'settlement_rule':'YES inside both bounds', 'multi_exchange':{'dispersion':.001},
                'quant_ensemble':{'p_above':.6}, 'features':{'return_15s':.001},
                'price_data':{'source':'CF RTI'}, 'input_snapshot':{'state_snapshot_ts':time.time()}}
    def analyze(ticker, **kwargs):
        a = original(ticker, **kwargs)
        a['model_state'] = copy.deepcopy(evidence)
        a['market'].update(yes_bid_size=20, no_bid_size=20)
        return a
    engine.analyze = analyze
    bot.engine = engine
    bot._paid_analysis_blocker = lambda ticker,a:None
    bot._entry_budget = lambda:5
    bot._analysis_with_cache('TEST')
    state = engine.calls[0]
    for key, value in evidence.items():
        assert state[key] == value
    assert len(state['swing_policies']) == 1
    costs = state['entry_verification']['costs_by_side']['yes']
    assert costs['entry_fee_per_contract'] > 0
    assert costs['stop_net_per_contract'] < 0
    assert costs['timeout_net_per_contract'] < 0
    assert state['entry_verification']['unavailable_evidence']


def test_jev_cannot_override_rejected_side(tmp_path):
    from test_net_profit import fast_analysis
    bot = direct(tmp_path)
    a = fast_analysis()
    a['jev']['_entry_verification'] = {
        'costs_by_side':{'yes':{'quantity':1}},
        'scout':{'sides':[{'side':'yes','blockers':['No recent recovery']}]}}
    assert bot._candidate_from_analysis(a) is None
    assert any('No recent recovery' in d.get('swing_blockers',[]) for d in a['eligibility']['diagnostics'])


def valid_answers():
    answers = {name:{'noul':.7} for name in ('settles_above','yes_swing_wins','no_swing_wins')}
    answers.update({name:{'score':3} for name in ('setup_quality','data_reliability','adverse_move_risk')})
    answers.update({name:{'choice':'wait'} for name in ('preferred_action','scalp_action')})
    answers['market_regime'] = {'choice':'chop'}
    answers.update({name:{'probabilities':{'target_first':.5,'stop_first':.3,'timeout_inside':.2}}
                    for name in ('yes_swing_outcome','no_swing_outcome')})
    return answers


@pytest.mark.parametrize('broken', ['missing_action','missing_outcome','nan_outcome','bad_total','missing_score','bad_regime'])
def test_incomplete_jev_response_is_rejected(broken):
    from dataclasses import replace
    from crypto_edge.config import SETTINGS
    from crypto_edge.jev import JevCrypto
    answers = valid_answers()
    if broken == 'missing_action': del answers['scalp_action']
    if broken == 'missing_outcome': del answers['yes_swing_outcome']
    if broken == 'nan_outcome': answers['yes_swing_outcome']['probabilities']['target_first'] = float('nan')
    if broken == 'bad_total': answers['yes_swing_outcome']['probabilities']['target_first'] = .9
    if broken == 'missing_score': del answers['data_reliability']
    if broken == 'bad_regime': answers['market_regime']['choice'] = 'unrecognized'
    client = JevCrypto(replace(SETTINGS,openrouter_api_key='test'))
    client._post = Mock(return_value=SimpleNamespace(json=lambda:{'answers':answers}))
    with pytest.raises(ValueError):
        client.analyze({'execution_mode':'jev_direct'})


def test_complete_wait_answer_remains_wait():
    from dataclasses import replace
    from crypto_edge.config import SETTINGS
    from crypto_edge.jev import JevCrypto
    client = JevCrypto(replace(SETTINGS,openrouter_api_key='test'))
    client._post = Mock(return_value=SimpleNamespace(json=lambda:{'answers':valid_answers()}))
    result = client.analyze({'execution_mode':'jev_direct'})
    assert result['scalp_action'] == 'wait'
    assert result['swing_outcomes']['configured']['yes']['source'] == 'jev_choice_distribution'
