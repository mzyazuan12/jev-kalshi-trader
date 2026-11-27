from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
import tempfile
import time

import pytest

from crypto_edge.assets import (
    CF_INDEX_BY_ASSET,
    DEFAULT_CRYPTO_SERIES,
    SUPPORTED_ASSETS,
    asset_of_market,
    asset_setting_key,
)
from crypto_edge.autobot import CryptoAutoTrader
from crypto_edge.cf_stream import CFBenchmarkStream
from crypto_edge.config import SETTINGS
from crypto_edge.kalshi import Kalshi


EXPECTED_ASSETS = ("BTC", "ETH", "SOL", "XRP", "DOGE", "BNB", "HYPE", "NEAR", "ZEC")


def test_supported_assets_have_exact_cf_index_and_15m_series():
    assert SUPPORTED_ASSETS == EXPECTED_ASSETS
    for asset in EXPECTED_ASSETS:
        assert Kalshi.cf_index_id(asset) == CF_INDEX_BY_ASSET[asset]
        assert f"KX{asset}15M" in DEFAULT_CRYPTO_SERIES
        assert asset_setting_key(asset) == f"enable_{asset.lower()}"


@pytest.mark.parametrize(
    "market,expected",
    [
        ({"ticker": "KXSOL15M-TEST"}, "SOL"),
        ({"event_ticker": "KXXRP-TEST"}, "XRP"),
        ({"title": "Dogecoin price in 15 minutes?"}, "DOGE"),
        ({"title": "Hyperliquid HYPE price today?"}, "HYPE"),
        ({"title": "Z-Cash price range"}, "ZEC"),
    ],
)
def test_market_asset_detection_covers_new_assets(market, expected):
    assert asset_of_market(market) == expected


def test_cf_stream_tracks_every_supported_rti():
    stream = CFBenchmarkStream(SimpleNamespace())
    stream._connected = True
    now_ms = int((time.time() - 24) * 1000)
    for index, asset in stream.INDEX_TO_ASSET.items():
        for offset in range(25):
            stream._handle({
                "type": "cfbenchmarks_value",
                "msg": {
                    "index_id": index,
                    "received_at": now_ms + offset * 1000,
                    "data": (
                        f'{{"type":"value","id":"{index}","time":{now_ms + offset * 1000},'
                        '"value":"1.25"}'
                    ),
                },
            })
        assert stream.meta(asset)["cf_latest"] == pytest.approx(1.25)
    stats = stream.stats()
    assert stats["assets_ready"] == len(EXPECTED_ASSETS)
    assert stats["assets_live_ready"] == len(EXPECTED_ASSETS)
    assert stats["assets_5hz_ready"] == 0
    assert stats["assets_total"] == len(EXPECTED_ASSETS)


def test_cf_stream_reports_only_observed_high_frequency_indices_as_5hz_ready():
    stream = CFBenchmarkStream(SimpleNamespace())
    stream._connected = True
    now_ms = int((time.time() - 4.8) * 1000)
    for asset in ("BTC", "ETH", "SOL", "XRP", "DOGE"):
        index = CF_INDEX_BY_ASSET[asset]
        for offset in range(25):
            stream._handle({
                "type": "cfbenchmarks_value_5hz",
                "msg": {
                    "index_id": index,
                    "source_ts_ms": now_ms + offset * 200,
                    "value_usd": "1.25",
                },
            })
    stats = stream.stats()
    assert stats["assets_5hz_ready"] == 5
    assert all(stream.meta(asset)["cf_5hz_ready"] for asset in ("BTC", "ETH", "SOL", "XRP", "DOGE"))
    assert all(not stream.meta(asset)["cf_5hz_ready"] for asset in ("BNB", "HYPE", "NEAR", "ZEC"))


class _DiscoveryEngine:
    def __init__(self, rows):
        self.rows = rows
        self.k = SimpleNamespace()
        self.streamed = []

    def discover(self):
        return {"markets": self.rows, "counts": {"all": len(self.rows)}}

    def set_market_stream(self, tickers):
        self.streamed = list(tickers)

    def wait_for_market_stream(self, tickers, timeout):
        return True

    def wait_for_reference_stream(self, assets, timeout):
        return True


def test_adaptive_discovery_covers_all_assets_before_extra_markets():
    rows = []
    for rank, asset in enumerate(EXPECTED_ASSETS):
        common = {
            "asset": asset,
            "seconds_to_close": 600,
            "yes_ask": 0.50,
            "no_ask": 0.51,
            "spread": 0.01,
            "volume_24h": 1000 - rank,
        }
        rows.append({**common, "ticker": f"{asset}-15M", "market_type": "15m"})
        rows.append({**common, "ticker": f"{asset}-RANGE", "market_type": "threshold"})

    with tempfile.TemporaryDirectory() as tmp:
        settings = replace(
            SETTINGS,
            db_path=str(Path(tmp) / "bot.sqlite3"),
            models_per_discovery_cycle=12,
        )
        engine = _DiscoveryEngine(rows)
        bot = CryptoAutoTrader(engine=engine, settings=settings)
        bot.update_runtime({"profit_mode": "adaptive"}, "APPLY LIVE SETTINGS")
        bot._discover_markets()

    tracked_assets = {row["asset"] for row in bot.tracked_markets}
    assert tracked_assets == set(EXPECTED_ASSETS)
    assert len(bot.tracked_markets) == 12
    assert sum(row["market_type"] == "15m" for row in bot.tracked_markets) == 9
    assert engine.streamed == [row["ticker"] for row in bot.tracked_markets]


def test_adaptive_discovery_keeps_wide_book_for_explicit_wait_decision():
    rows = []
    for asset in EXPECTED_ASSETS:
        rows.append({
            "asset": asset,
            "ticker": f"{asset}-15M",
            "market_type": "15m",
            "seconds_to_close": 600,
            "yes_ask": 1.0 if asset == "NEAR" else 0.51,
            "no_ask": 0.0 if asset == "NEAR" else 0.53,
            "spread": 0.03 if asset == "SOL" else 0.01,
            "volume_24h": 100,
        })

    with tempfile.TemporaryDirectory() as tmp:
        settings = replace(
            SETTINGS,
            db_path=str(Path(tmp) / "bot.sqlite3"),
            models_per_discovery_cycle=12,
        )
        bot = CryptoAutoTrader(engine=_DiscoveryEngine(rows), settings=settings)
        bot.update_runtime({"profit_mode": "adaptive"}, "APPLY LIVE SETTINGS")
        bot._discover_markets()

    assert {row["asset"] for row in bot.tracked_markets} == set(EXPECTED_ASSETS)
    assert next(row for row in bot.tracked_markets if row["asset"] == "SOL")["spread"] == 0.03
    assert next(row for row in bot.tracked_markets if row["asset"] == "NEAR")["yes_ask"] == 1.0
