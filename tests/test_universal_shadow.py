from __future__ import annotations

import time
import sqlite3

import pytest

from crypto_edge.universal import (Universe, compact_game_stats, compact_live_data, evidence_gate, effective_fee_coefficient,
                                   latest_source_timestamp, live_path_gate, scalp_costs)
from crypto_edge.universal_shadow import ShadowLedger, SharedJevBudget, UniversalJev, UniversalShadow


def market(ticker="KXGAME-26SEP27-YES", *, series="KXGAME"):
    return {"ticker":ticker,"series_ticker":series,"event_ticker":ticker.rsplit("-",1)[0],
            "market_type":"binary","rules_primary":"Official league result",
            "close_time":"2099-01-01T00:00:00Z","yes_bid_dollars":"0.40",
            "yes_ask_dollars":"0.41","yes_ask_size_fp":"50","volume_24h_fp":"1000"}


class PageAPI:
    def __init__(self):
        self.calls = []

    def market_page(self, *, cursor, mve_filter):
        self.calls.append((cursor,mve_filter))
        if mve_filter == "exclude":
            if not cursor:
                return [market("KXGAME-A")], "next"
            return [market("KXOTHER-B",series="KXOTHER")], ""
        return [{**market("COMBO-A"),"is_provisional":True}], ""


def test_universe_rotates_pages_and_excludes_combos():
    api = PageAPI()
    scout = Universe(api)
    scout.scan()
    scout.scan()
    assert [m["ticker"] for m in scout.watchlist()] == ["KXGAME-A","KXOTHER-B"]
    assert scout.sweeps["standard"] == 1
    assert scout.sweeps["all"] == 2
    assert api.calls[:2] == [("","exclude"),("",None)]
    assert api.calls[2] == ("next","exclude")


def test_watchlist_diversifies_series():
    scout = Universe(PageAPI())
    for i in range(10):
        row = market(f"KXGAME-{i}")
        scout.candidates[row["ticker"]] = {**row,"_watch_score":100-i,"_seen_ts":time.time()}
    other = market("KXOTHER-A",series="KXOTHER")
    scout.candidates[other["ticker"]] = {**other,"_watch_score":1,"_seen_ts":time.time()}
    tickers = [m["ticker"] for m in scout.watchlist()]
    assert len(tickers) == 4
    assert "KXOTHER-A" in tickers


def test_fee_and_live_evidence_are_fail_closed():
    row = market()
    series = {"fee_type":"quadratic","fee_multiplier":1,
              "settlement_sources":[{"name":"Official league"}]}
    now = time.time()
    current = {"live_data":{"type":"game","is_historical":False,
                            "details":{"score":7,"observed_at":now-1}}}
    assert effective_fee_coefficient(row,series) == pytest.approx(.07)
    assert effective_fee_coefficient(row,{**series,"fee_type":"quadratic_with_maker_fees"}) == pytest.approx(.07)
    assert evidence_gate(row,series,current,now) == []
    assert "Event-triggered early close is possible" in evidence_gate(
        {**row,"can_close_early":True,"early_close_condition":"winner declared"},series,current,now)
    assert "Event data has no fresh source timestamp" in evidence_gate(
        row,series,{"live_data":{**current["live_data"],"details":{"score":7}}},now)
    assert "Current event-specific live data unavailable" in evidence_gate(
        row,series,{"live_data":{**current["live_data"],"is_historical":True}},now)
    assert "Series taker fee is unknown" in evidence_gate(
        row,{**series,"fee_type":"flat"},current,now)
    assert effective_fee_coefficient(row,{**series,"fee_multiplier":None},
                                     {"fee_type_override":"quadratic","fee_multiplier_override":2}) == pytest.approx(.14)
    assert latest_source_timestamp({"timeseries":[{"t":int((now-1)*1000),"v":42}]}) == pytest.approx(now-1,abs=.001)
    recent = compact_live_data({"timeseries":list(range(500))})["timeseries"]
    assert recent["total_count"] == 500
    assert recent["recent"] == list(range(380,500))


def test_scalp_requires_future_executable_bid_above_round_trip_cost():
    book = {"yes_ask":.41,"yes_bid":.40,"quote_source":"kalshi_ws_orderbook",
            "book_consistent":True,"market_stream_connected":True,"quote_event_age_ms":100}
    costs = scalp_costs(book,"yes",5,.07)
    assert costs["timeout_net_usd"] < 0 < costs["target_net_usd"]
    features = {"kalshi_yes_60s_coverage":45,"kalshi_yes_60s_bid_high":.43,
                "kalshi_yes_60s_bid_low":.39,"kalshi_yes_15s_bid_change":.01}
    assert live_path_gate(book,features,costs,"yes") == []
    assert "Short-term bid is falling" in live_path_gate(book,
        {**features,"kalshi_yes_15s_bid_change":-.01},costs,"yes")


def signal(now: float):
    return {"created_ts":now,"deadline_ts":now+60,"ticker":"KXGAME-A",
            "event_ticker":"KXGAME","series":"KXGAME","category":"Sports","side":"yes","action":"buy_yes",
            "input_snapshot_ts":now,"source_ts":now-1,"book_generation":3,
            "entry_ask":.41,"initial_bid":.40,"initial_bid_size":5,
            "execution_verified":1,"target_bid":.49,"stop_bid":.37,
            "qty":5,"fee_coeff":.07,"slippage":.01,
            "target_p":.6,"stop_p":.2,"timeout_p":.2,"estimated_ev":.05}


class PathStream:
    def __init__(self, point, *, generation=3):
        self.point = point
        self.generation = generation

    def book_path(self, ticker, after_ts, through_ts):
        return [self.point] if after_ts <= self.point["t"] <= through_ts else []

    def book_path_state(self, ticker):
        return {"generation":self.generation,"connected":True,"dropped_until":None}


def test_shadow_labels_real_bid_and_censors_reconnect(tmp_path):
    now = time.time()-5
    ledger = ShadowLedger(tmp_path/"signals.sqlite3")
    ledger.record(signal(now))
    assert ledger.pending_tickers() == {"KXGAME-A"}
    stream = PathStream({"t":now+2,"yes_bid":.50,"yes_bid_size":5,"generation":3})
    assert ledger.resolve(stream,now+4) == 1
    assert ledger.summary()["counts"] == {"target":1}
    assert ledger.promotion("KXGAME","yes")["eligible"] is False
    ledger.record(signal(now+1))
    broken = PathStream({"t":now+3,"yes_bid":.50,"yes_bid_size":5,"generation":4},generation=4)
    assert ledger.resolve(broken,now+4) == 1
    assert ledger.summary()["counts"] == {"target":1,"censored":1}


def test_shadow_timeout_uses_unchanged_continuous_book(tmp_path):
    now = time.time()-70
    ledger = ShadowLedger(tmp_path/"signals.sqlite3")
    ledger.record(signal(now))
    stream = PathStream({"t":now-1,"yes_bid":.40,"generation":3})
    assert ledger.resolve(stream,time.time()) == 1
    assert ledger.summary()["counts"] == {"timeout":1}


def test_shadow_target_requires_enough_executable_bid_size(tmp_path):
    now = time.time()-70
    ledger = ShadowLedger(tmp_path/"signals.sqlite3")
    ledger.record(signal(now))
    thin = PathStream({"t":now+2,"yes_bid":.50,"yes_bid_size":2,"generation":3})
    assert ledger.resolve(thin,time.time()) == 1
    assert ledger.summary()["verified_counts"] == {"censored":1}
    assert ledger.summary()["recent"][0]["shadow_net"] is None


def test_old_price_only_labels_do_not_promote(tmp_path):
    path = tmp_path/"signals.sqlite3"
    ledger = ShadowLedger(path)
    old = signal(time.time()-70)
    old.pop("execution_verified")
    old.pop("initial_bid_size")
    ledger.record(old)
    stream = PathStream({"t":old["created_ts"]+2,"yes_bid":.50,"yes_bid_size":5,"generation":3})
    ledger.resolve(stream,time.time())
    assert ledger.summary()["counts"]["target"] == 1
    assert ledger.promotion("KXGAME","yes")["independent_samples"] == 0


def test_promotion_deduplicates_correlated_contracts_from_one_event(tmp_path):
    ledger = ShadowLedger(tmp_path/"signals.sqlite3")
    now = time.time()-90
    ledger.record(signal(now))
    ledger.record({**signal(now+1),"ticker":"KXGAME-B"})
    with ledger.connect() as con:
        con.execute("UPDATE signals SET status='target',shadow_net=0.25")
    assert ledger.promotion("KXGAME","yes")["independent_samples"] == 1


def test_restart_censors_unfinished_shadow_path(tmp_path):
    ledger = ShadowLedger(tmp_path/"signals.sqlite3")
    ledger.record(signal(time.time()))
    assert ledger.censor_pending() == 1
    assert ledger.pending_tickers() == set()
    assert ledger.summary()["counts"] == {"censored":1}


class FakeResponse:
    def json(self):
        return {"answers":{"action":{"choice":"buy_yes"},
                           "yes_path":{"probabilities":{"target_first":.6,"stop_first":.2,"timeout":.2}},
                           "no_path":{"probabilities":{"target_first":.4,"stop_first":.3,"timeout":.3}},
                           "data_quality":{},"adverse_risk":{"score":1}}}


class FakeJev:
    def __init__(self):
        self.settings = type("Settings",(),{"jev_model":"test"})()

    def _post(self, payload):
        return FakeResponse()


def test_jev_rejects_missing_quality_score():
    with pytest.raises(ValueError,match="data_quality"):
        UniversalJev(FakeJev()).evaluate({})


def test_shared_jev_budget_reserves_before_calls_and_honors_cost_cap(tmp_path):
    path = tmp_path/"bot.sqlite3"
    with sqlite3.connect(path) as con:
        con.executescript("""CREATE TABLE runtime_settings(key TEXT PRIMARY KEY,value TEXT);
            CREATE TABLE state(key TEXT PRIMARY KEY,value TEXT);
            CREATE TABLE jev_calls(id INTEGER PRIMARY KEY,ts REAL,ticker TEXT,input_tokens INTEGER DEFAULT 0,
                estimated_cost_usd REAL,cost_source TEXT);""")
        con.executemany("INSERT INTO runtime_settings VALUES(?,?)",[
            ("profit_mode","jev_direct"),("jev_max_cost_day","0.002"),
            ("jev_max_calls_hour","0"),("jev_max_calls_day","0"),
            ("jev_min_call_interval_seconds","0"),("jev_min_market_interval_seconds","0")])
        con.execute("INSERT INTO state VALUES('cost_controls_started_ts',?)",(str(time.time()-100),))
    budget = SharedJevBudget(path)
    first = budget.reserve("KXGAME-A")
    assert first is not None
    assert budget.reserve("KXGAME-B") is None  # Second worst-case reservation would exceed cap.
    budget.settle(first,{"input_tokens":1000})
    second = budget.reserve("KXGAME-B")
    assert second is not None
    budget.settle(second,{"input_tokens":1000})
    with sqlite3.connect(path) as con:
        con.execute("UPDATE runtime_settings SET value='price_only' WHERE key='profit_mode'")
    assert budget.reserve("KXGAME-C") is None
    assert budget.reserve("KXGAME-C",allow_when_price_only=True) is not None


def test_sports_stats_require_exact_milestone_and_recent_score(tmp_path):
    now = time.time()
    ticker = "KXWNBATOTAL-26SEP28ATLWSH"
    milestone = {"id":"game-1","category":"Sports","type":"basketball_game",
                 "start_date":"2026-09-27T00:00:00Z","title":"ATL at WSH",
                 "related_event_tickers":[ticker],"source_ids":{"source_3_id":"sr:game:1"}}
    payload = {"pbp":{"periods":[{"number":3,"events":[{"plays":[
        {"wall_clock":now-1,"home_points":56,"away_points":53,"description":"Basket"}]}]}]}}
    compact = compact_game_stats(payload,milestone)
    assert compact["details"]["recent_score_plays"][0]["home_points"] == 56
    assert latest_source_timestamp(compact["details"]) == pytest.approx(now-1)
    class SportsAPI:
        def milestones_for_event(self, event_ticker):
            return [milestone]
        def game_stats(self, milestone_id):
            return payload
    scout = UniversalShadow(kalshi=SportsAPI(),stream=object(),
                            ledger=ShadowLedger(tmp_path/"ledger.sqlite3"),
                            jev=object(),budget=object())
    live, reason = scout._sports_live_data(ticker,{"product_metadata":{"competition_scope":"Point Total"}})
    assert reason == "" and live["live_data"]["type"] == "game_stats"
    assert evidence_gate(market(ticker),{"settlement_sources":[{"name":"league"}],
                      "fee_type":"quadratic","fee_multiplier":1},live,now) == []
    assert scout._sports_live_data(ticker,{"product_metadata":{"competition_scope":"Player Points"}})[0] is None
    milestone["related_event_tickers"] = ["different-event"]
    scout._milestone_cache.clear()
    assert scout._sports_live_data(ticker,{"product_metadata":{"competition_scope":"Point Total"}})[0] is None
