from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
import threading
import time

import numpy as np
import pytest

from crypto_edge.autobot import CryptoAutoTrader
from crypto_edge.cf_stream import CFBenchmarkStream
from crypto_edge.config import SETTINGS
from crypto_edge.engine import CryptoEngine
from crypto_edge.kalshi_market_stream import KalshiMarketStream
from crypto_edge.market_data import PriceLoader
from test_active_candidates import analysis


class _ExactStream:
    def series(self, asset, seconds, *, require_5hz=False):
        now = time.time()
        return np.asarray([now - 5 + i * .2 for i in range(30)]), np.asarray([84000 + i for i in range(30)])

    def meta(self, asset):
        return {
            "cf_stream_connected": True,
            "cf_stream_age_seconds": .1,
            "cf_source_age_seconds": .1,
            "cf_5hz_stream_age_seconds": .1,
            "cf_5hz_source_age_seconds": .1,
            "cf_5hz_points_30s": 30,
        }


class _NoRestKalshi:
    def __init__(self):
        self.history_calls = 0
        self.live_calls = 0

    def cfbenchmarks_history(self, asset, span):
        self.history_calls += 1
        raise AssertionError("fresh 5 Hz stream must skip CF history")

    def event_live_data(self, event, range_hint):
        self.live_calls += 1
        raise AssertionError("fresh 5 Hz stream must skip event live-data")

    @staticmethod
    def cf_index_id(asset):
        return "BRTI"


def test_fresh_5hz_stream_skips_rate_governed_rest_reads():
    loader = PriceLoader(_ExactStream())
    loader.external = SimpleNamespace(bundle=lambda asset: {"coinbase_mid": 84000.0})
    kalshi = _NoRestKalshi()

    bundle = loader.load(kalshi=kalshi, event_ticker="EVENT", asset="BTC")

    assert bundle.is_exact_cf_5hz is True
    assert bundle.is_exact_cf_live is True
    assert bundle.is_proxy is False
    assert kalshi.history_calls == 0
    assert kalshi.live_calls == 0


class _OneSecondStream(_ExactStream):
    def series(self, asset, seconds, *, require_5hz=False):
        if require_5hz:
            return np.asarray([]), np.asarray([])
        return super().series(asset, seconds, require_5hz=False)

    def meta(self, asset):
        return {
            "cf_stream_connected": True,
            "cf_stream_age_seconds": .1,
            "cf_source_age_seconds": .1,
            "cf_5hz_stream_age_seconds": None,
            "cf_5hz_source_age_seconds": None,
            "cf_5hz_points_30s": 0,
        }


def test_fresh_one_second_rti_is_exact_live_data_when_5hz_is_unavailable():
    loader = PriceLoader(_OneSecondStream())
    loader.external = SimpleNamespace(bundle=lambda asset: {"coinbase_mid": 84000.0})
    kalshi = _NoRestKalshi()

    bundle = loader.load(kalshi=kalshi, event_ticker="EVENT", asset="BNB")

    assert bundle.is_exact_cf_live is True
    assert bundle.is_exact_cf_5hz is False
    assert "1Hz" in bundle.source
    assert kalshi.history_calls == 0
    assert kalshi.live_calls == 0


def test_cf_stream_distinguishes_5hz_from_the_slower_channel():
    stream = CFBenchmarkStream(SimpleNamespace())
    stream._connected = True
    now_ms = int((time.time() - 4.8) * 1000)
    for i in range(25):
        stream._handle({
            "type": "cfbenchmarks_value_5hz",
            "msg": {"index_id": "BRTI", "source_ts_ms": now_ms + i * 200, "value_usd": "84000"},
        })

    _, fast = stream.series("BTC", require_5hz=True)
    meta = stream.meta("BTC")
    assert len(fast) == 25
    assert meta["cf_5hz_ready"] is True


def test_cf_stream_sequence_gap_invalidates_live_freshness():
    stream = CFBenchmarkStream(SimpleNamespace())
    stream._connected = True
    now_ms = int(time.time() * 1000)
    stream._handle({
        "type": "cfbenchmarks_value",
        "sid": 7,
        "seq": 1,
        "msg": {
            "index_id": "BNBUSD_RTI",
            "received_at": now_ms,
            "data": f'{{"type":"value","id":"BNBUSD_RTI","time":{now_ms},"value":"600.00"}}',
        },
    })
    with pytest.raises(RuntimeError, match="sequence gap"):
        stream._handle({
            "type": "cfbenchmarks_value",
            "sid": 7,
            "seq": 3,
            "msg": {
                "index_id": "BNBUSD_RTI",
                "received_at": now_ms + 1000,
                "data": f'{{"type":"value","id":"BNBUSD_RTI","time":{now_ms + 1000},"value":"601.00"}}',
            },
        })
    meta = stream.meta("BNB")
    assert meta["cf_stream_connected"] is False
    assert meta["cf_stream_age_seconds"] is None
    assert meta["cf_stream_sequence_errors"] == 1


def test_exact_stream_resnapshots_after_external_enrichment():
    class AdvancingStream:
        def __init__(self):
            self.version = 0

        def series(self, asset, seconds, *, require_5hz=False):
            now = time.time()
            base = 84000.0 + self.version
            return (
                np.asarray([now - 5 + i * .2 for i in range(30)]),
                np.asarray([base + i for i in range(30)]),
            )

        def meta(self, asset):
            return {
                "cf_stream_connected": True,
                "cf_stream_age_seconds": .1,
                "cf_source_age_seconds": .1,
                "cf_5hz_stream_age_seconds": .1,
                "cf_5hz_source_age_seconds": .1,
            }

    stream = AdvancingStream()
    loader = PriceLoader(stream)

    class ImmediateExternal:
        def bundle(self, asset):
            stream.version = 10
            return {"coinbase_mid": 84000.0}

    loader.external = ImmediateExternal()
    bundle = loader.load(kalshi=_NoRestKalshi(), event_ticker="EVENT", asset="BTC")
    assert bundle.prices[-1] == pytest.approx(84039.0)


def test_discovery_market_cache_avoids_repeated_metadata_reads(tmp_path):
    settings = replace(SETTINGS, db_path=str(Path(tmp_path) / "cache.sqlite3"))
    engine = CryptoEngine(settings)
    calls = []
    market = {"ticker": "KXBTC15M-TEST", "event_ticker": "EVENT"}
    engine.k = SimpleNamespace(get_market=lambda ticker: calls.append(ticker) or dict(market))

    engine._cache_market(market)
    assert engine._market_for_analysis("KXBTC15M-TEST") == market
    assert calls == []


def test_parallel_analysis_honors_configured_worker_bound_and_keeps_order(tmp_path):
    settings = replace(
        SETTINGS,
        db_path=str(Path(tmp_path) / "parallel.sqlite3"),
        analysis_workers=3,
    )
    engine = SimpleNamespace(k=None)
    bot = CryptoAutoTrader(engine=engine, settings=settings)
    tickers = [f"KXBTC15M-{i}" for i in range(6)]
    bot.tracked_markets = [{"ticker": ticker} for ticker in tickers]
    active = 0
    maximum = 0
    lock = threading.Lock()

    def delayed_analysis(ticker):
        nonlocal active, maximum
        with lock:
            active += 1
            maximum = max(maximum, active)
        time.sleep(.04)
        with lock:
            active -= 1
        row = analysis(seconds=600, market_type="15m", preferred="buy_yes")
        row["ticker"] = ticker
        return row

    bot._analysis_with_cache = delayed_analysis
    bot._refresh_candidates_and_maybe_enter(allow_entries=False)

    assert 2 <= maximum <= 3
    assert list(bot.latest_analyses) == tickers


def test_subscription_change_requires_a_new_book_snapshot():
    stream = KalshiMarketStream(SimpleNamespace())
    stream._desired = {"TEST"}
    stream._books["TEST"] = {"yes": {.48: 1.0}, "no": {.51: 1.0}}
    stream._book_meta["TEST"] = {"book_sequence": 5}
    stream._ticker["TEST"] = {"yes_bid": .48}

    stream.set_markets(["OTHER"])
    stream.set_markets(["TEST"])

    assert "TEST" not in stream._books
    assert stream.snapshot("TEST") is None
