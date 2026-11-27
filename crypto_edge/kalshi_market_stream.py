from __future__ import annotations

import asyncio
from collections import defaultdict, deque
import json
import threading
import time
from typing import Any


class KalshiMarketStream:
    """Sequence-checked Kalshi top-of-book and trade stream.

    Kalshi's ticker, public-trade, and order-book delta messages carry exchange
    millisecond timestamps.  We retain those timestamps and a local nanosecond
    receipt clock separately so callers never confuse precision with latency.
    """

    WS_URL = "wss://external-api-ws.kalshi.com/trade-api/ws/v2"

    def __init__(self, kalshi):
        self.k = kalshi
        self._lock = threading.RLock()
        self._desired: set[str] = set()
        self._subscribed: set[str] = set()
        self._ticker: dict[str, dict[str, Any]] = {}
        self._books: dict[str, dict[str, dict[float, float]]] = {}
        self._book_meta: dict[str, dict[str, Any]] = {}
        self._trades: dict[str, deque[dict[str, Any]]] = defaultdict(lambda: deque(maxlen=250))
        self._quote_history = defaultdict(lambda: deque(maxlen=1800))
        # Every executable top-of-book change is retained for short-path
        # forecast labels. One-second chart samples miss fast target/stop hits.
        self._book_path = defaultdict(lambda: deque(maxlen=6000))
        self._book_path_dropped_until: dict[str, float] = {}
        self._update_callback = None
        self._generation = 0
        self._seq_by_sid: dict[int, int] = {}
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._connected = False
        self._started = False
        self._reconnects = 0
        self._last_error: str | None = None
        self._last_message_rx_ns: int | None = None

    def start(self) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._stop.clear()
            self._started = True
            self._thread = threading.Thread(target=self._runner, daemon=True, name="kalshi-market-stream")
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def set_update_callback(self, callback) -> None:
        """Notify the scheduler after a book update, outside the stream lock."""
        self._update_callback = callback

    def set_markets(self, tickers: list[str] | set[str]) -> None:
        wanted = {str(t).strip().upper() for t in tickers if str(t).strip()}
        with self._lock:
            # A previously complete book is invalid after a subscription change.
            # Drop it now so a re-added ticker cannot be treated as sequence-safe
            # until Kalshi sends a new snapshot for this subscription generation.
            changed = self._desired.symmetric_difference(wanted)
            for ticker in changed:
                self._books.pop(ticker, None)
                self._book_meta.pop(ticker, None)
                self._ticker.pop(ticker, None)
                self._quote_history.pop(ticker, None)
                self._book_path.pop(ticker, None)
                self._book_path_dropped_until.pop(ticker, None)
            self._desired = wanted

    def wait_ready(self, tickers: list[str] | set[str], timeout: float = 1.5) -> bool:
        wanted = {str(t).strip().upper() for t in tickers if str(t).strip()}
        deadline = time.monotonic() + max(0.0, float(timeout))
        while time.monotonic() < deadline:
            with self._lock:
                if wanted and all(t in self._books for t in wanted):
                    return True
            time.sleep(0.02)
        return False

    def _runner(self) -> None:
        asyncio.run(self._loop())

    async def _connect(self):
        import websockets

        headers = self.k._headers("GET", "/trade-api/ws/v2")
        kwargs = {"ping_interval": 10, "ping_timeout": 10, "close_timeout": 3, "max_queue": 4096}
        try:
            return await websockets.connect(self.WS_URL, additional_headers=headers, **kwargs)
        except TypeError:
            return await websockets.connect(self.WS_URL, extra_headers=headers, **kwargs)

    async def _loop(self) -> None:
        delay = 0.25
        while not self._stop.is_set():
            with self._lock:
                desired = set(self._desired)
            if not desired:
                await asyncio.sleep(0.05)
                continue
            try:
                async with await self._connect() as ws:
                    with self._lock:
                        # Sequence numbers restart for a new connection.  Old
                        # deltas cannot prove that a newly subscribed book is
                        # complete, so require a fresh snapshot before use.
                        for ticker in desired:
                            self._books.pop(ticker, None)
                            self._book_meta.pop(ticker, None)
                            self._ticker.pop(ticker, None)
                        self._connected = True
                        self._generation += 1
                        self._subscribed = set(desired)
                        self._seq_by_sid.clear()
                    delay = 0.25
                    for command_id, channel in enumerate(("ticker", "trade", "orderbook_delta"), 1):
                        await ws.send(json.dumps({
                            "id": command_id,
                            "cmd": "subscribe",
                            "params": {"channels": [channel], "market_tickers": sorted(desired)},
                        }))
                    while not self._stop.is_set():
                        with self._lock:
                            changed = self._desired != self._subscribed
                        if changed:
                            break
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=0.25)
                        except asyncio.TimeoutError:
                            continue
                        data = json.loads(raw)
                        if data.get("type") == "error":
                            raise RuntimeError(f"Kalshi stream error: {(data.get('msg') or {}).get('msg') or data.get('msg')}")
                        self._handle(data)
            except Exception as exc:
                with self._lock:
                    self._last_error = str(exc)
                    self._reconnects += 1
                await asyncio.sleep(delay)
                delay = min(8.0, delay * 1.8)
            finally:
                with self._lock:
                    self._connected = False
                    self._subscribed.clear()

    @staticmethod
    def _number(value: Any) -> float | None:
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    def _check_seq(self, data: dict[str, Any]) -> None:
        sid = data.get("sid")
        seq = data.get("seq")
        if sid is None or seq is None:
            return
        sid_i, seq_i = int(sid), int(seq)
        previous = self._seq_by_sid.get(sid_i)
        if previous is not None and seq_i != previous + 1:
            raise RuntimeError(f"Kalshi stream sequence gap sid={sid_i}: expected {previous + 1}, got {seq_i}")
        self._seq_by_sid[sid_i] = seq_i

    def _handle(self, data: dict[str, Any]) -> None:
        typ = str(data.get("type") or "")
        if typ not in {"ticker", "trade", "orderbook_snapshot", "orderbook_delta"}:
            return
        self._check_seq(data)
        msg = data.get("msg") or {}
        ticker = str(msg.get("market_ticker") or "").upper()
        if not ticker:
            return
        rx_ns = time.time_ns()
        mono_ns = time.monotonic_ns()
        exchange_ts_ms = msg.get("ts_ms")
        try:
            exchange_ts_ms = int(exchange_ts_ms) if exchange_ts_ms is not None else None
        except (TypeError, ValueError):
            exchange_ts_ms = None
        notify = False
        with self._lock:
            self._last_message_rx_ns = rx_ns
            if typ == "ticker":
                yes_bid = self._number(msg.get("yes_bid_dollars"))
                yes_ask = self._number(msg.get("yes_ask_dollars"))
                row = {
                    "yes_bid": yes_bid,
                    "yes_ask": yes_ask,
                    "no_bid": 1.0 - yes_ask if yes_ask is not None else None,
                    "no_ask": 1.0 - yes_bid if yes_bid is not None else None,
                    "yes_bid_size": self._number(msg.get("yes_bid_size_fp")),
                    "yes_ask_size": self._number(msg.get("yes_ask_size_fp")),
                    "last_trade_price": self._number(msg.get("price_dollars")),
                    "last_trade_size": self._number(msg.get("last_trade_size_fp")),
                    "volume": self._number(msg.get("volume_fp")),
                    "open_interest": self._number(msg.get("open_interest_fp")),
                    "quote_exchange_ts_ms": exchange_ts_ms,
                    "quote_rx_ns": rx_ns,
                    "_mono_rx_ns": mono_ns,
                }
                self._ticker[ticker] = row
                return
            if typ == "trade":
                self._trades[ticker].append({
                    "trade_id": msg.get("trade_id"),
                    "yes_price": self._number(msg.get("yes_price_dollars")),
                    "no_price": self._number(msg.get("no_price_dollars")),
                    "count": self._number(msg.get("count_fp")),
                    "taker_side": msg.get("taker_outcome_side") or msg.get("taker_side"),
                    "ts_ms": exchange_ts_ms,
                    "rx_ns": rx_ns,
                })
                return
            if typ == "orderbook_snapshot":
                def levels(key: str) -> dict[float, float]:
                    out: dict[float, float] = {}
                    for item in msg.get(key) or []:
                        if not isinstance(item, (list, tuple)) or len(item) < 2:
                            continue
                        price, qty = self._number(item[0]), self._number(item[1])
                        if price is not None and qty is not None and qty > 0:
                            out[price] = qty
                    return out

                self._books[ticker] = {
                    "yes": levels("yes_dollars_fp") or levels("yes_dollars"),
                    "no": levels("no_dollars_fp") or levels("no_dollars"),
                }
            else:
                side = str(msg.get("side") or "")
                price, delta = self._number(msg.get("price_dollars")), self._number(msg.get("delta_fp"))
                if side not in {"yes", "no"} or price is None or delta is None:
                    return
                book = self._books.setdefault(ticker, {"yes": {}, "no": {}})[side]
                qty = book.get(price, 0.0) + delta
                if qty <= 1e-9:
                    book.pop(price, None)
                else:
                    book[price] = qty
            self._book_meta[ticker] = {
                "book_sequence": int(data.get("seq")) if data.get("seq") is not None else None,
                "quote_exchange_ts_ms": exchange_ts_ms,
                "quote_rx_ns": rx_ns,
                "_mono_rx_ns": mono_ns,
            }
            book = self._books[ticker]
            yes, no = max(book["yes"], default=None), max(book["no"], default=None)
            if yes is not None and no is not None and yes <= 1 - no:
                if len(self._book_path[ticker]) == self._book_path[ticker].maxlen:
                    self._book_path_dropped_until[ticker] = self._book_path[ticker][0]["t"]
                self._book_path[ticker].append({
                    "t": rx_ns / 1_000_000_000,
                    "yes_bid": yes, "yes_ask": 1-no,
                    "no_bid": no, "no_ask": 1-yes,
                    "yes_bid_size": book["yes"][yes], "yes_ask_size": book["no"][no],
                    "no_bid_size": book["no"][no], "no_ask_size": book["yes"][yes],
                    "generation": self._generation,
                    "sequence": data.get("seq"),
                })
                notify = True
                second = rx_ns // 1_000_000_000
                point = {"t": second, "yes_bid": yes, "yes_ask": 1-no,
                         "no_bid": no, "no_ask": 1-yes}
                history = self._quote_history[ticker]
                if history and history[-1]["t"] == second:
                    history[-1] = point
                else:
                    history.append(point)
        if notify and self._update_callback is not None:
            try:
                self._update_callback(ticker)
            except Exception:
                # An observer must never break sequence-checked market data.
                pass

    def book_path(self, ticker: str, after_ts: float, through_ts: float) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(p) for p in self._book_path.get(str(ticker).upper(), ())
                    if after_ts <= p["t"] <= through_ts]

    def book_path_state(self, ticker: str) -> dict[str, Any]:
        with self._lock:
            ticker = str(ticker).upper()
            return {"generation": self._generation,
                    "connected": self._connected and ticker in self._subscribed,
                    "dropped_until": self._book_path_dropped_until.get(ticker)}

    def quote_features(self, ticker: str) -> dict[str, float]:
        """Observed executable contract prices, independent of spot direction."""
        with self._lock:
            points = list(self._quote_history.get(str(ticker).upper(), ()))
        result = {}
        now = time.time()
        for seconds in (15, 60, 300):
            rows = [p for p in points if now-seconds <= p["t"] <= now]
            if len(rows) < 2:
                continue
            for side in ("yes", "no"):
                bids = [p[f"{side}_bid"] for p in rows]
                ask = rows[-1][f"{side}_ask"]
                prefix = f"kalshi_{side}_{seconds}s"
                result[prefix+"_bid_low"] = min(bids)
                result[prefix+"_bid_high"] = max(bids)
                result[prefix+"_bid_change"] = bids[-1]-bids[0]
                result[prefix+"_rebound"] = bids[-1]-min(bids)
                result[prefix+"_upside_to_observed_high"] = max(bids)-ask
                result[prefix+"_coverage"] = rows[-1]["t"]-rows[0]["t"]
        return result

    def quote_points(self, ticker: str) -> list[dict[str, Any]]:
        """One-second contract bid/ask samples, oldest first."""
        with self._lock:
            return [dict(p) for p in self._quote_history.get(str(ticker).upper(), ())]

    def snapshot(self, ticker: str) -> dict[str, Any] | None:
        ticker = str(ticker).upper()
        with self._lock:
            ticker_row = dict(self._ticker.get(ticker) or {})
            raw_book = self._books.get(ticker)
            book = ({side: dict(levels) for side, levels in raw_book.items()} if raw_book else None)
            meta = dict(self._book_meta.get(ticker) or {})
            connected = self._connected and ticker in self._subscribed
        if not ticker_row and not book:
            return None
        row = ticker_row
        if book:
            yes_bid, yes_size = max(book["yes"].items(), default=(None, None), key=lambda x: x[0])
            no_bid, no_size = max(book["no"].items(), default=(None, None), key=lambda x: x[0])
            row.update({
                "yes_bid": yes_bid,
                "yes_bid_size": yes_size,
                "yes_ask": 1.0 - no_bid if no_bid is not None else None,
                "yes_ask_size": no_size,
                "no_bid": no_bid,
                "no_bid_size": no_size,
                "no_ask": 1.0 - yes_bid if yes_bid is not None else None,
                "no_ask_size": yes_size,
                "yes_near_depth": sum(q for p, q in book["yes"].items() if yes_bid is not None and p >= yes_bid - 0.03),
                "no_near_depth": sum(q for p, q in book["no"].items() if no_bid is not None and p >= no_bid - 0.03),
            })
            row.update({k: v for k, v in meta.items() if v is not None})
        mono_ns = row.pop("_mono_rx_ns", None)
        row.update({
            "quote_source": "kalshi_ws_orderbook" if book else "kalshi_ws_ticker",
            "market_stream_connected": connected,
            "book_consistent": bool(book),
            "book_generation": self._generation if book else None,
            "quote_event_age_ms": ((time.monotonic_ns() - mono_ns) / 1_000_000.0) if mono_ns else None,
        })
        return row

    def trade_metrics(self, ticker: str) -> dict[str, Any]:
        with self._lock:
            trades = list(self._trades.get(str(ticker).upper()) or [])
        if not trades:
            return {"kalshi_trade_momentum": 0.0, "kalshi_trade_count": 0.0, "kalshi_trade_source": "kalshi_ws"}
        prices = [float(x["yes_price"]) for x in trades if x.get("yes_price") is not None]
        first = prices[max(0, len(prices) - 20)] if prices else None
        last = prices[-1] if prices else None
        buy_yes = sum(float(x.get("count") or 0) for x in trades[-50:] if x.get("taker_side") == "yes")
        buy_no = sum(float(x.get("count") or 0) for x in trades[-50:] if x.get("taker_side") == "no")
        total = buy_yes + buy_no
        newest = trades[-1]
        return {
            "kalshi_trade_momentum": (last - first) if last is not None and first is not None else 0.0,
            "kalshi_trade_count": float(len(trades)),
            "kalshi_last_trade_probability": last,
            "kalshi_taker_imbalance": ((buy_yes - buy_no) / total) if total > 0 else 0.0,
            "kalshi_last_trade_ts_ms": newest.get("ts_ms"),
            "kalshi_trade_source": "kalshi_ws",
        }

    def stats(self) -> dict[str, Any]:
        with self._lock:
            now_ns = time.time_ns()
            return {
                "started": self._started,
                "connected": self._connected,
                "subscribed_markets": len(self._subscribed),
                "books_ready": sum(ticker in self._books for ticker in self._subscribed),
                "tickers_ready": sum(ticker in self._ticker for ticker in self._subscribed),
                "reconnects": self._reconnects,
                "last_error": self._last_error,
                "last_message_age_ms": ((now_ns - self._last_message_rx_ns) / 1_000_000.0) if self._last_message_rx_ns else None,
                "timestamp_precision": "exchange event milliseconds; local receipt nanoseconds",
            }
