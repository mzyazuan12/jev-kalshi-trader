from __future__ import annotations

import base64
import math
import random
import re
import threading
import time
import uuid
from pathlib import Path
from typing import Any

import requests
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from .config import SETTINGS, Settings
from .assets import CF_INDEX_BY_ASSET

PREFIX = "/trade-api/v2"


class KalshiAPIError(RuntimeError):
    def __init__(self, status_code: int, method: str, path: str, payload: str):
        self.status_code = int(status_code)
        self.method = method
        self.path = path
        self.payload = payload
        super().__init__(f"Kalshi {method} {path} -> HTTP {status_code}: {payload}")


class Kalshi:
    def __init__(self, settings: Settings = SETTINGS, timeout: float = 10.0):
        self.settings = settings
        self.base = settings.kalshi_base_url
        self.timeout = timeout
        self.s = requests.Session()
        self.s.headers.update({"User-Agent": "JEV-Crypto-Live/1.0"})
        self._session_owner = threading.get_ident()
        self._worker_sessions = threading.local()
        self._key = None
        self._key_lock = threading.Lock()
        self.market_stream = None
        self._exchange_index_cache: dict[str, int] = {}
        self._exchange_index_lock = threading.Lock()
        self._rate_lock = threading.Lock()
        self._stats_lock = threading.Lock()
        self._rate_buckets: dict[str, tuple[float, float]] = {}
        self._stats = {
            "requests": 0,
            "429s": 0,
            "retries": 0,
            "last_429": None,
            "last_error": None,
        }

    def _session(self):
        # requests.Session is not documented as safe for concurrent mutation.
        # Keep the original session for its owning thread (also preserving
        # callers that configure/replace self.s) and isolate all other threads.
        if threading.get_ident() == self._session_owner:
            return self.s
        session = getattr(self._worker_sessions, "session", None)
        if session is None:
            session = requests.Session()
            session.headers.update({"User-Agent": "JEV-Crypto-Live/1.0"})
            self._worker_sessions.session = session
        return session

    # ----------------------------- HTTP -----------------------------
    def _throttle(self, bucket: str) -> None:
        rps = max(0.25, float(self.settings.kalshi_write_rps if bucket.startswith("write")
                              else self.settings.kalshi_read_rps))
        # A one-second local bucket permits a short burst after idle while
        # staying below the conservative configured sustained rate. Explicitly
        # routed single orders have separate exchange-shard Write buckets.
        capacity = max(1.0, rps)
        with self._rate_lock:
            now = time.monotonic()
            tokens, last = self._rate_buckets.get(bucket, (capacity, now))
            tokens = min(capacity, tokens + (now-last)*rps)
            tokens -= 1.0
            self._rate_buckets[bucket] = (tokens, now)
            wait = max(0.0, -tokens/rps)
        if wait > 0:
            time.sleep(wait)

    def _load_key(self):
        if self._key is None:
            with self._key_lock:
                if self._key is None:
                    if not self.settings.kalshi_private_key_path:
                        raise RuntimeError("KALSHI_PRIVATE_KEY_PATH is not configured")
                    self._key = serialization.load_pem_private_key(
                        Path(self.settings.kalshi_private_key_path).read_bytes(), password=None
                    )
        return self._key

    def _headers(self, method: str, path: str) -> dict[str, str]:
        if not self.settings.kalshi_api_key_id:
            raise RuntimeError("KALSHI_API_KEY_ID is not configured")
        ts = str(int(time.time() * 1000))
        signed_path = path.split("?", 1)[0]
        message = f"{ts}{method.upper()}{signed_path}".encode("utf-8")
        key = self._load_key()
        if isinstance(key, Ed25519PrivateKey):
            signature = key.sign(message)
        else:
            signature = key.sign(
                message,
                padding.PSS(
                    mgf=padding.MGF1(hashes.SHA256()),
                    salt_length=padding.PSS.DIGEST_LENGTH,
                ),
                hashes.SHA256(),
            )
        return {
            "KALSHI-ACCESS-KEY": self.settings.kalshi_api_key_id,
            "KALSHI-ACCESS-TIMESTAMP": ts,
            "KALSHI-ACCESS-SIGNATURE": base64.b64encode(signature).decode("ascii"),
            "Content-Type": "application/json",
        }

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
        authenticated: bool = False,
        bucket: str = "read",
    ) -> dict[str, Any]:
        last = None
        retries = max(0, int(self.settings.kalshi_429_max_retries))
        for attempt in range(retries + 1):
            self._throttle(bucket)
            headers = self._headers(method, path) if authenticated else None
            try:
                response = self._session().request(
                    method,
                    self.base + path,
                    params=params,
                    json=body,
                    headers=headers,
                    timeout=self.timeout,
                )
            except requests.RequestException as exc:
                with self._stats_lock:
                    self._stats["last_error"] = str(exc)
                if attempt >= retries:
                    raise
                time.sleep(min(3.0, 0.2 * (2**attempt)) + random.uniform(0, 0.1))
                continue

            with self._stats_lock:
                self._stats["requests"] += 1
            if response.status_code != 429:
                if not response.ok:
                    raw = (response.text or "").strip()
                    try:
                        parsed = response.json()
                        if isinstance(parsed, dict):
                            bits = []
                            for key in ("code", "message", "details", "service"):
                                if parsed.get(key) not in (None, ""):
                                    bits.append(f"{key}={parsed.get(key)}")
                            if bits:
                                raw = "; ".join(bits)
                    except Exception:
                        pass
                    raw = raw[:1200] or "(empty error body)"
                    with self._stats_lock:
                        self._stats["last_error"] = f"HTTP {response.status_code}: {raw}"
                    raise KalshiAPIError(response.status_code, method.upper(), path, raw)
                if not response.content:
                    return {}
                return response.json()

            with self._stats_lock:
                self._stats["429s"] += 1
                self._stats["last_429"] = time.time()
            last = response
            if attempt >= retries:
                break
            with self._stats_lock:
                self._stats["retries"] += 1
            retry_after = response.headers.get("Retry-After")
            try:
                wait = float(retry_after) if retry_after else 0.0
            except ValueError:
                wait = 0.0
            if wait <= 0:
                wait = min(6.0, self.settings.kalshi_429_backoff_base * (2**attempt))
                wait += random.uniform(0.0, min(0.25, wait * 0.2))
            time.sleep(wait)

        if last is not None:
            last.raise_for_status()
        raise RuntimeError("Kalshi request failed")

    def get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        return self._request("GET", path, params=params, bucket="read")

    def auth_get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        return self._request("GET", path, params=params, authenticated=True, bucket="read")

    def auth_post(self, path: str, body: dict[str, Any], *, bucket: str = "write") -> dict[str, Any]:
        return self._request("POST", path, body=body, authenticated=True, bucket=bucket)

    def rate_stats(self) -> dict[str, Any]:
        with self._stats_lock:
            return dict(self._stats)

    # ------------------------- public market data --------------------
    def list_markets(
        self,
        *,
        status: str = "open",
        series_ticker: str | None = None,
        event_ticker: str | None = None,
        max_pages: int = 1,
    ) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        cursor = ""
        for _ in range(max(1, int(max_pages))):
            params: dict[str, Any] = {"status": status, "limit": 200}
            if series_ticker:
                params["series_ticker"] = series_ticker
            if event_ticker:
                params["event_ticker"] = event_ticker
            if cursor:
                params["cursor"] = cursor
            payload = self.get(f"{PREFIX}/markets", params)
            out.extend(payload.get("markets", []))
            cursor = str(payload.get("cursor") or "")
            if not cursor:
                break
        return out

    def market_page(self, *, cursor: str = "", limit: int = 200,
                    mve_filter: str | None = None) -> tuple[list[dict[str, Any]], str]:
        """One page of all open Predictions markets for incremental discovery."""
        params: dict[str, Any] = {"status": "open", "limit": min(200, max(1, int(limit)))}
        if cursor:
            params["cursor"] = cursor
        if mve_filter:
            params["mve_filter"] = mve_filter
        payload = self.get(f"{PREFIX}/markets", params)
        return list(payload.get("markets") or []), str(payload.get("cursor") or "")

    def get_series(self, ticker: str) -> dict[str, Any]:
        """Authoritative category, settlement source and fee multiplier."""
        payload = self.get(f"{PREFIX}/series/{ticker}")
        return dict(payload.get("series") or {})

    def get_market(self, ticker: str) -> dict[str, Any]:
        payload = self.get(f"{PREFIX}/markets/{ticker}")
        market = payload.get("market", payload)
        try:
            if market.get("exchange_index") is not None:
                with self._exchange_index_lock:
                    self._exchange_index_cache[str(ticker)] = int(market["exchange_index"])
        except (TypeError, ValueError):
            pass
        return market

    def exchange_index_for_market(self, ticker: str) -> int:
        """Resolve Kalshi's matching-engine shard for an order.

        Current Kalshi market objects expose `exchange_index`; V2 order writes accept
        the same field.  Never guess for a live order when the market can tell us.
        """
        with self._exchange_index_lock:
            cached = self._exchange_index_cache.get(ticker)
        if cached is not None:
            return int(cached)
        market = self.get_market(ticker)
        raw = market.get("exchange_index")
        if raw is None:
            # Older/unsharded markets behave as exchange 0.
            idx = 0
        else:
            idx = int(raw)
        with self._exchange_index_lock:
            self._exchange_index_cache[ticker] = idx
        return idx

    def get_event(self, event_ticker: str, with_nested: bool = True) -> dict[str, Any]:
        payload = self.get(
            f"{PREFIX}/events/{event_ticker}",
            {"with_nested_markets": str(bool(with_nested)).lower()},
        )
        return payload.get("event", payload)

    def orderbook(self, ticker: str, depth: int = 20) -> dict[str, Any]:
        return self.get(f"{PREFIX}/markets/{ticker}/orderbook", {"depth": depth})

    def trades(self, ticker: str, limit: int = 100) -> list[dict[str, Any]]:
        try:
            return self.get(
                f"{PREFIX}/markets/trades", {"ticker": ticker, "limit": min(1000, limit)}
            ).get("trades", [])
        except Exception:
            return []

    def event_live_data(self, event_ticker: str, range_hint: str = "15min") -> dict[str, Any]:
        return self.get(
            f"{PREFIX}/live_data/events/{event_ticker}", {"range": range_hint}
        )

    def milestones_for_event(self, event_ticker: str) -> list[dict[str, Any]]:
        """Find the official milestone linked to a specific sports event."""
        payload = self.get(f"{PREFIX}/milestones",
                           {"related_event_ticker": event_ticker, "limit": 50})
        return list(payload.get("milestones") or [])

    def game_stats(self, milestone_id: str) -> dict[str, Any]:
        return self.get(f"{PREFIX}/live_data/milestone/{milestone_id}/game_stats")

    @staticmethod
    def cf_index_id(asset: str) -> str:
        asset = asset.upper()
        try:
            return CF_INDEX_BY_ASSET[asset]
        except KeyError as exc:
            raise ValueError(f"Unsupported CF asset: {asset}") from exc

    def cfbenchmarks_latest(self, asset: str) -> dict[str, Any]:
        """Official CF Benchmarks value through Kalshi's authenticated passthrough."""
        return self.auth_get(
            f"{PREFIX}/cfbenchmarks/values",
            {"id": self.cf_index_id(asset)},
        )

    def cfbenchmarks_history(self, asset: str, timespan: str = "HOUR") -> dict[str, Any]:
        """Official CF Benchmarks history. May require Kalshi account entitlement."""
        from datetime import datetime, timezone
        # Kalshi validates the timestamp at the requested bucket boundary.  A
        # current-time value (for example 05:32:54) is rejected for HOUR with
        # "Timestamp is not truncated to the expected granularity".
        now = datetime.now(timezone.utc)
        span = str(timespan).upper()
        if span == "HOUR":
            now = now.replace(minute=0, second=0, microsecond=0)
        elif span == "DAY":
            now = now.replace(hour=0, minute=0, second=0, microsecond=0)
        stamp = now.isoformat(timespec="seconds").replace("+00:00", "Z")
        return self.auth_get(
            f"{PREFIX}/cfbenchmarks/history/values",
            {"id": self.cf_index_id(asset), "timespan": timespan, "timestamp": stamp},
        )

    @staticmethod
    def num(value: Any, default: float | None = None) -> float | None:
        try:
            return float(value)
        except (TypeError, ValueError):
            return default

    @staticmethod
    def close_time(market: dict[str, Any]) -> str | None:
        # These crypto contracts fix their reference window at trading close.
        # Expected expiration is payout processing, often five minutes later;
        # expiration_time can be a week later. Neither is a forecast deadline.
        value = market.get("close_time")
        return str(value) if value else None

    @staticmethod
    def strike_of(market: dict[str, Any]) -> float | None:
        for key in ("floor_strike", "strike", "target", "target_price"):
            value = market.get(key)
            try:
                if value is not None:
                    return float(value)
            except (TypeError, ValueError):
                pass
        text = " ".join(
            str(market.get(k) or "")
            for k in ("title", "subtitle", "yes_sub_title", "rules_primary")
        )
        patterns = (
            r"target(?:\s+price)?[:\s]+\$?([0-9][0-9,]*(?:\.[0-9]+)?)",
            r"at\s+least\s+\$?([0-9][0-9,]*(?:\.[0-9]+)?)",
            r"\$([0-9][0-9,]*(?:\.[0-9]+)?)\s+or\s+above",
            r"above\s+\$?([0-9][0-9,]*(?:\.[0-9]+)?)",
            r"\$([0-9][0-9,]*(?:\.[0-9]+)?)\s+target",
        )
        for pattern in patterns:
            m = re.search(pattern, text, re.I)
            if m:
                return float(m.group(1).replace(",", ""))
        return None

    def microstructure(self, market: dict[str, Any]) -> dict[str, Any]:
        yb = self.num(market.get("yes_bid_dollars"))
        ya = self.num(market.get("yes_ask_dollars"))
        nb = self.num(market.get("no_bid_dollars"))
        na = self.num(market.get("no_ask_dollars"))
        if ya is None and nb is not None:
            ya = 1.0 - nb
        if na is None and yb is not None:
            na = 1.0 - yb
        midpoint = (
            (yb + ya) / 2.0
            if yb is not None and ya is not None
            else self.num(market.get("last_price_dollars"))
        )
        return {
            "yes_bid": yb,
            "yes_ask": ya,
            "no_bid": nb,
            "no_ask": na,
            "midpoint": midpoint,
            "spread": ya - yb if ya is not None and yb is not None else None,
            "volume": self.num(market.get("volume_fp"), 0.0) or 0.0,
            "volume_24h": self.num(market.get("volume_24h_fp"), 0.0) or 0.0,
            "open_interest": self.num(market.get("open_interest_fp"), 0.0) or 0.0,
            "liquidity": self.num(market.get("liquidity_dollars"), 0.0) or 0.0,
        }

    @staticmethod
    def _levels(book: dict[str, Any], key: str) -> list[tuple[float, float]]:
        raw = book.get(key) or []
        levels: list[tuple[float, float]] = []
        for row in raw:
            if not isinstance(row, (list, tuple)) or len(row) < 2:
                continue
            try:
                levels.append((float(row[0]), float(row[1])))
            except (TypeError, ValueError):
                continue
        return levels

    def top_of_book(self, ticker: str, depth: int = 20) -> dict[str, Any]:
        if self.market_stream is not None:
            live = self.market_stream.snapshot(ticker)
            if live and live.get("market_stream_connected") and live.get("book_consistent"):
                return live
        data = self.orderbook(ticker, depth=depth)
        book = data.get("orderbook_fp", data.get("orderbook", data))
        yes = self._levels(book, "yes_dollars")
        no = self._levels(book, "no_dollars")
        yes_bid, yes_bid_size = max(yes, default=(None, None), key=lambda x: x[0] or -1)
        no_bid, no_bid_size = max(no, default=(None, None), key=lambda x: x[0] or -1)
        yes_ask = 1.0 - no_bid if no_bid is not None else None
        no_ask = 1.0 - yes_bid if yes_bid is not None else None
        yes_depth = sum(q for p, q in yes if yes_bid is not None and p >= max(0, yes_bid - 0.03))
        no_depth = sum(q for p, q in no if no_bid is not None and p >= max(0, no_bid - 0.03))
        return {
            "yes_bid": yes_bid,
            "yes_bid_size": yes_bid_size,
            "yes_ask": yes_ask,
            "yes_ask_size": no_bid_size,
            "no_bid": no_bid,
            "no_bid_size": no_bid_size,
            "no_ask": no_ask,
            "no_ask_size": yes_bid_size,
            "yes_near_depth": yes_depth,
            "no_near_depth": no_depth,
            "quote_source": "kalshi_rest_orderbook",
            "market_stream_connected": False,
            "book_consistent": False,
            "quote_rx_ns": time.time_ns(),
            "quote_event_age_ms": 0.0,
        }

    def market_snapshot(self, market: dict[str, Any], include_book: bool = True) -> dict[str, Any]:
        snap = self.microstructure(market)
        book = {}
        if include_book:
            try:
                book = self.top_of_book(str(market.get("ticker")))
            except Exception:
                book = {}
        for key in ("yes_bid", "yes_ask", "no_bid", "no_ask"):
            if book.get(key) is not None:
                snap[key] = book[key]
        if snap.get("yes_bid") is not None and snap.get("yes_ask") is not None:
            snap["spread"] = float(snap["yes_ask"]) - float(snap["yes_bid"])
            snap["midpoint"] = (float(snap["yes_ask"]) + float(snap["yes_bid"])) / 2.0
        snap.update({k: v for k, v in book.items() if k not in snap})
        ydepth = float(snap.get("yes_near_depth") or 0)
        ndepth = float(snap.get("no_near_depth") or 0)
        denom = ydepth + ndepth
        snap["book_imbalance"] = (ydepth - ndepth) / denom if denom > 0 else 0.0
        return snap

    # -------------------------- authenticated data -------------------
    def get_balance(self) -> dict[str, Any]:
        return self.auth_get(
            f"{PREFIX}/portfolio/balance",
            {"subaccount": self.settings.kalshi_subaccount},
        )

    @staticmethod
    def shard_balances(payload: dict[str, Any]) -> dict[int, float]:
        out: dict[int, float] = {}
        for row in payload.get("balance_breakdown") or []:
            if not isinstance(row, dict):
                continue
            try:
                out[int(row.get("exchange_index"))] = float(row.get("balance") or 0)
            except (TypeError, ValueError):
                continue
        return out

    def transfer_event_cash(self, source_shard: int, dest_shard: int, dollars: float) -> dict[str, Any]:
        """Move event-contract cash between exchange shards. Amount is centicents."""
        amount = int(math.floor(float(dollars) * 10000 + 1e-6))
        if amount <= 0 or int(source_shard) == int(dest_shard):
            raise ValueError("transfer amount must be positive and shards must differ")
        sub = int(self.settings.kalshi_subaccount)
        return self.auth_post(
            f"{PREFIX}/portfolio/intra_exchange_instance_transfer",
            {
                "source": "event_contract",
                "destination": "event_contract",
                "amount": amount,
                "source_exchange_shard": int(source_shard),
                "destination_exchange_shard": int(dest_shard),
                "source_subaccount": sub,
                "destination_subaccount": sub,
            },
        )

    def get_positions(self, limit: int = 1000) -> list[dict[str, Any]]:
        data = self.auth_get(
            f"{PREFIX}/portfolio/positions",
            {
                "limit": limit,
                "count_filter": "position",
                "subaccount": self.settings.kalshi_subaccount,
            },
        )
        return data.get("market_positions", data.get("positions", []))

    def get_fills(self, ticker: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        params: dict[str, Any] = {
            "limit": limit,
            "subaccount": self.settings.kalshi_subaccount,
        }
        if ticker:
            params["ticker"] = ticker
        return self.auth_get(f"{PREFIX}/portfolio/fills", params).get("fills", [])

    # ------------------------------ orders ---------------------------
    def create_v2_order(
        self,
        *,
        ticker: str,
        book_side: str,
        contracts: float,
        yes_price: float,
        reduce_only: bool = False,
        time_in_force: str = "immediate_or_cancel",
        client_order_id: str | None = None,
        exchange_index: int | None = None,
    ) -> dict[str, Any]:
        if not self.settings.live_fully_armed:
            raise RuntimeError(
                "Real-money crypto bot is not fully armed. Configure Kalshi credentials, "
                "ENABLE_LIVE_TRADING=I_UNDERSTAND and AUTOBOT_ARM=I_ACCEPT_REAL_MONEY_RISK."
            )
        if book_side not in {"bid", "ask"}:
            raise ValueError("book_side must be bid or ask")
        path = f"{PREFIX}/portfolio/events/orders"
        # V2 request prices are fixed-point dollar strings with at most 4 decimals.
        # Responses may use 6; sending 6 on create is rejected as precision -6.
        # Event-contract executable prices must stay inside the normal 1c..99c range.
        p = round(float(yes_price), 4)
        if not (0.01 <= p <= 0.99):
            raise ValueError(f"V2 event order price must be between 0.01 and 0.99; got {p}")
        c = float(contracts)
        if c <= 0:
            raise ValueError("contracts must be positive")
        idx = self.exchange_index_for_market(ticker) if exchange_index is None else int(exchange_index)
        body: dict[str, Any] = {
            "ticker": ticker,
            "side": book_side,
            "count": f"{c:.2f}",
            "price": f"{p:.4f}",
            "time_in_force": time_in_force,
            "client_order_id": client_order_id or str(uuid.uuid4()),
            "self_trade_prevention_type": "taker_at_cross",
            "cancel_order_on_pause": True,
            "reduce_only": bool(reduce_only),
            "exchange_index": idx,
        }
        if self.settings.kalshi_subaccount:
            body["subaccount"] = self.settings.kalshi_subaccount
        try:
            result = self.auth_post(path, body, bucket=f"write:{idx}" if idx >= 1 else "write")
        except KalshiAPIError as exc:
            # Include sanitized routing/order metadata in the message; never log keys.
            raise KalshiAPIError(
                exc.status_code, exc.method, exc.path,
                f"{exc.payload}; ticker={ticker}; side={book_side}; count={body['count']}; "
                f"price={body['price']}; exchange_index={idx}; tif={time_in_force}; reduce_only={bool(reduce_only)}"
            ) from exc
        if isinstance(result, dict):
            result.setdefault("_exchange_index", idx)
        return result

    def buy_outcome(self, ticker: str, outcome_side: str, contracts: float, outcome_ask: float,
                    exchange_index: int | None = None):
        side = outcome_side.lower()
        if side == "yes":
            return self.create_v2_order(
                ticker=ticker,
                book_side="bid",
                contracts=contracts,
                yes_price=float(outcome_ask),
                exchange_index=exchange_index,
            )
        if side == "no":
            return self.create_v2_order(
                ticker=ticker,
                book_side="ask",
                contracts=contracts,
                yes_price=1.0 - float(outcome_ask),
                exchange_index=exchange_index,
            )
        raise ValueError("outcome_side must be yes or no")

    def sell_outcome(self, ticker: str, outcome_side: str, contracts: float, outcome_bid: float,
                     exchange_index: int | None = None):
        side = outcome_side.lower()
        if side == "yes":
            return self.create_v2_order(
                ticker=ticker,
                book_side="ask",
                contracts=contracts,
                yes_price=float(outcome_bid),
                reduce_only=True,
                exchange_index=exchange_index,
            )
        if side == "no":
            return self.create_v2_order(
                ticker=ticker,
                book_side="bid",
                contracts=contracts,
                yes_price=1.0 - float(outcome_bid),
                reduce_only=True,
                exchange_index=exchange_index,
            )
        raise ValueError("outcome_side must be yes or no")
