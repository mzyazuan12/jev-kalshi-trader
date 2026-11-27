import time
import pytest

from crypto_edge.kalshi_market_stream import KalshiMarketStream


class DummyKalshi:
    pass


def test_stream_builds_sequence_checked_executable_book():
    stream = KalshiMarketStream(DummyKalshi())
    stream._connected = True
    stream._subscribed = {"TEST"}
    stream._handle({
        "type": "orderbook_snapshot", "sid": 3, "seq": 1,
        "msg": {
            "market_ticker": "TEST",
            "yes_dollars_fp": [["0.4800", "7.00"], ["0.4700", "3.00"]],
            "no_dollars_fp": [["0.5000", "5.00"]],
        },
    })
    stream._handle({
        "type": "orderbook_delta", "sid": 3, "seq": 2,
        "msg": {"market_ticker": "TEST", "side": "no", "price_dollars": "0.5100",
                "delta_fp": "2.00", "ts_ms": int(time.time() * 1000)},
    })
    snap = stream.snapshot("TEST")
    assert snap["yes_bid"] == .48
    assert snap["yes_ask"] == .49
    assert snap["yes_ask_size"] == 2
    assert snap["quote_source"] == "kalshi_ws_orderbook"
    assert snap["book_sequence"] == 2
    assert snap["book_consistent"]


def test_stream_rejects_sequence_gap():
    stream = KalshiMarketStream(DummyKalshi())
    stream._handle({"type": "trade", "sid": 8, "seq": 10,
                    "msg": {"market_ticker": "TEST", "yes_price_dollars": ".5", "count_fp": "1"}})
    try:
        stream._handle({"type": "trade", "sid": 8, "seq": 12,
                        "msg": {"market_ticker": "TEST", "yes_price_dollars": ".5", "count_fp": "1"}})
    except RuntimeError as exc:
        assert "sequence gap" in str(exc)
    else:
        raise AssertionError("sequence gap was accepted")


def test_stream_trade_metrics_preserve_exchange_milliseconds():
    stream = KalshiMarketStream(DummyKalshi())
    stream._handle({"type": "trade", "sid": 4, "seq": 1,
                    "msg": {"market_ticker": "TEST", "yes_price_dollars": ".45", "count_fp": "3",
                            "taker_outcome_side": "yes", "ts_ms": 1234567890123}})
    stream._handle({"type": "trade", "sid": 4, "seq": 2,
                    "msg": {"market_ticker": "TEST", "yes_price_dollars": ".48", "count_fp": "1",
                            "taker_outcome_side": "no", "ts_ms": 1234567890456}})
    metrics = stream.trade_metrics("TEST")
    assert metrics["kalshi_trade_momentum"] == pytest.approx(.03)
    assert metrics["kalshi_last_trade_ts_ms"] == 1234567890456
    assert metrics["kalshi_taker_imbalance"] == .5
