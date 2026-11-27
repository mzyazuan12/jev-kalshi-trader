from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import patch
import time
import pytest
from crypto_edge.opportunities import local_value_rows
from test_active_candidates import make_bot, analysis


def snapshot():
    a = analysis(seconds=300, model=.8, quant=.9, yes_ask=.5, preferred='buy_yes')
    a.update(created_ts=time.time(), signal_source='local_quant', jev=None,
             forecast={'model_probabilities':{'gaussian':.91,'bootstrap':.90,'heavy_tail':.89}})
    a['price'].update(latest=84000, points=300, exact_cf_live=True, proxy=False,
                      cf_stream_connected=True,cf_stream_age_seconds=.1,cf_source_age_seconds=.1)
    a['features']={'coverage_300s':120,'last_sample_age_seconds':.1}
    a['market'].update(yes_bid=.49,yes_ask=.5,no_bid=.5,no_ask=.51,
                       yes_bid_size=10,yes_ask_size=10,no_bid_size=10,no_ask_size=10,
                       market_stream_connected=True, book_consistent=True,
                       quote_source='kalshi_ws_orderbook', quote_event_age_ms=10,spread=.01)
    return a


def local_bot(tmp_path):
    b = make_bot(tmp_path)
    b.update_runtime({'profit_mode':'adaptive','local_value_enabled':True}, 'APPLY LIVE SETTINGS')
    b._entry_budget = lambda:5
    return b


def test_local_value_is_available_with_exhausted_jev_budget(tmp_path):
    b=local_bot(tmp_path)
    b.update_runtime({'jev_max_cost_day':.00001}, 'APPLY LIVE SETTINGS')
    b.engine=SimpleNamespace(analyze=lambda *args,**kwargs:snapshot(),
                             jev=SimpleNamespace(analyze=lambda *args:pytest.fail('Paid call')))
    a=b._analysis_with_cache('KXBTC-TEST')
    c=b._candidate_from_analysis(a)
    assert c is not None and c.signal_source=='local_quant'
    assert c.expected_net_usd>=.05
    assert b._jev_budget()['calls_day']==0
    assert a['jev'] is None


@pytest.mark.parametrize('failure', ['stale','disconnect','missing_components','disagreement','wide','thin','proxy','short_history','nan','tiny_net'])
def test_local_route_rejects_bad_inputs(tmp_path,failure):
    b=local_bot(tmp_path);a=snapshot()
    if failure=='stale': a['created_ts']-=3
    if failure=='disconnect': a['market']['market_stream_connected']=False
    if failure=='missing_components': a['forecast']['model_probabilities']={}
    if failure=='disagreement': a['forecast']['model_probabilities']['heavy_tail']=.4
    if failure=='wide': a['market']['yes_bid']=.4;a['market']['no_ask']=.6
    if failure=='thin': a['market']['yes_bid_size']=.1
    if failure=='proxy': a['price']['proxy']=True
    if failure=='short_history': a['features']['coverage_300s']=10
    if failure=='nan': a['forecast']['model_probabilities']['heavy_tail']=float('nan')
    if failure=='tiny_net': a['model_p_above']=.54
    assert b._candidate_from_analysis(a) is None


def test_local_path_cannot_run_when_disabled(tmp_path):
    b=local_bot(tmp_path)
    b.update_runtime({'local_value_enabled':False}, 'APPLY LIVE SETTINGS')
    assert b._candidate_from_analysis(snapshot()) is None


def test_no_side_uses_worst_component_in_correct_direction(tmp_path):
    b=local_bot(tmp_path);a=snapshot()
    a['model_p_above']=.2;a['quant_p_above']=.1
    a['forecast']['model_probabilities']={'gaussian':.09,'bootstrap':.10,'heavy_tail':.11}
    c=b._candidate_from_analysis(a)
    assert c is not None and c.side=='no'
    assert c.model_probability==pytest.approx(.8)


def execution_bot(tmp_path):
    b=local_bot(tmp_path);a=snapshot();orders=[]
    b.engine=SimpleNamespace(analyze=lambda *args,**kwargs:deepcopy(a))
    b.entries_enabled=True;b._risk_allows_entry=lambda c:True
    b._position_size=lambda *args:3;b._fund_shard_for_entry=lambda *args:None
    b.k=SimpleNamespace(exchange_index_for_market=lambda t:2,top_of_book=lambda t:dict(a['market']),
                        get_balance=lambda:{'balance_dollars':'20'},
                        buy_outcome=lambda ticker,side,qty,ask: orders.append((qty,ask)) or {'fill_count':qty,'average_fill_price':ask,'order_id':'mock'})
    return b,a,orders


def test_local_execution_rechecks_without_jev_cache(tmp_path):
    b,a,orders=execution_bot(tmp_path)
    assert b._cache_get(a['ticker']) is None
    assert b._enter(b._candidate_from_analysis(a))
    assert orders==[(3,.5)]
    assert b._jev_budget()['calls_day']==0


def test_local_execution_rejects_signal_expired_during_funding(tmp_path):
    b,a,orders=execution_bot(tmp_path)
    clock=[a['created_ts']]
    b._fund_shard_for_entry=lambda *args:clock.__setitem__(0,clock[0]+3)
    with patch('crypto_edge.autobot.now_ts',side_effect=lambda:clock[0]):
        assert not b._enter(b._candidate_from_analysis(a))
    assert orders==[]


def test_budget_reports_release_time(tmp_path):
    b=local_bot(tmp_path)
    b.update_runtime({'jev_max_cost_day':.002}, 'APPLY LIVE SETTINGS')
    token=b._reserve_jev_call('A')
    assert token is not None
    budget=b._jev_budget()
    assert budget['budget_exhausted']
    assert budget['next_budget_release_ts']>time.time()+86000


def test_all_asset_decisions_are_retained(tmp_path):
    b=local_bot(tmp_path)
    analyses={}
    for i in range(16):
        a=snapshot();a['ticker']=f'KXBTC-{i}'
        b._candidate_from_analysis(a);analyses[a['ticker']]=a
    rows=b._decision_rows(analyses,[])
    assert len({r['ticker'] for r in rows})==16
    assert all(r['signal_source']=='local_quant' for r in rows)


def test_jev_only_screen_does_not_veto_using_local_forecast(tmp_path):
    b = local_bot(tmp_path)
    a = snapshot()
    a['model_p_above'] = .5
    a['market'].update(yes_ask=.51, yes_bid=.49, no_ask=.51, no_bid=.49)
    b.update_runtime({'local_value_enabled': False}, 'APPLY LIVE SETTINGS')
    assert b._paid_analysis_blocker(a['ticker'], a) is None
    b.update_runtime({'local_value_enabled': True}, 'APPLY LIVE SETTINGS')
    assert 'Screened upside' in b._paid_analysis_blocker(a['ticker'], a)
