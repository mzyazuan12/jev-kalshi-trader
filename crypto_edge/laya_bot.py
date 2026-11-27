"""Laya book bot: page the Kalshi book, decide that page, then trade.

Each tick reads the next listing page and sends changed binary contracts to
the local model before the cursor moves on. The idle interval waits only
after the cursor finishes, so a sweep is not a scan loop that never orders.
Markets whose quote has not changed are not sent to the model again.
Open positions exit on the live bid and do not wait on another decision.

Laya chooses the side. The paying exchange shard, not the account total,
caps the order. Fee math decides whether any bid can net a profit.
A confident answer is not a measured edge, and a fill is not guaranteed.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import threading
import time
from typing import Any
import uuid

from .engine import parse_time
from .risk import estimated_taker_fee


SCALP_QUESTIONS: dict[str, dict[str, Any]] = {
    "scalp_action": {
        "type": "choice",
        "instructions": (
            "Pick the contract side to buy for a fee-positive scalp, or wait. "
            "Use only the supplied book, rules, seconds left, and the fee-positive bid named for each side. "
            "A low price is not a reason to buy. Buy a side only when its bid can reach the named fee-positive "
            "exit before the stop and before the hold window ends. Prefer wait when the book, rules, or timing conflict."
        ),
        "criteria": {
            "buy_yes": "YES bid is the side that can reach its fee-positive exit before the stop",
            "buy_no": "NO bid is the side that can reach its fee-positive exit before the stop",
            "wait": "Neither side has a clean fee-positive exit on this book",
        },
    },
    "quick_exit": {
        "type": "noul",
        "instructions": (
            "Will the side you chose print an executable bid at or above its named fee-positive exit "
            "before the bid falls by the stop and before the hold window ends? Timeout is failure."
        ),
        "criteria": {
            "false": "the bid does not clear fees before the stop or the window",
            "true": "the bid clears fees before the stop and the window",
        },
        "labels": {"false": "B", "true": "A"},
    },
}


def _num(value: Any, default: float = float("nan")) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _cents(value: float) -> int | None:
    if not math.isfinite(value):
        return None
    return int(round(value * 100))


def min_profitable_bid(entry_ask: float, qty: float, coeff: float) -> float | None:
    """Smallest 1-cent bid at which a round trip nets more than zero."""
    if qty < 1 or not 0.01 <= entry_ask <= 0.98:
        return None
    entry_fee = estimated_taker_fee(qty, entry_ask, coeff)
    bid = math.floor(entry_ask * 100 + 1e-9) / 100 + 0.01
    bid = round(bid, 2)
    while bid <= 0.99 + 1e-9:
        exit_fee = estimated_taker_fee(qty, bid, coeff)
        net = (bid - entry_ask) * qty - entry_fee - exit_fee
        if net > 1e-9:
            return round(bid, 2)
        bid = round(bid + 0.01, 2)
    return None


def round_trip_net(entry_ask: float, exit_bid: float, qty: float, coeff: float) -> float:
    entry_fee = estimated_taker_fee(qty, entry_ask, coeff)
    exit_fee = estimated_taker_fee(qty, exit_bid, coeff)
    return (exit_bid - entry_ask) * qty - entry_fee - exit_fee


def account_balances(payload: dict[str, Any]) -> tuple[float, dict[int, float]]:
    """Total dollars plus per-shard dollars. Shard rows are already in dollars."""
    total = float("nan")
    if isinstance(payload, dict) and payload.get("balance_dollars") not in (None, ""):
        total = _num(payload.get("balance_dollars"))
    if not math.isfinite(total) and isinstance(payload, dict) and payload.get("balance") not in (None, ""):
        cents = _num(payload.get("balance"))
        total = cents / 100.0 if math.isfinite(cents) else float("nan")
    shards: dict[int, float] = {}
    for row in (payload.get("balance_breakdown") if isinstance(payload, dict) else None) or []:
        if not isinstance(row, dict) or row.get("exchange_index") in (None, ""):
            continue
        try:
            shards[int(row["exchange_index"])] = max(0.0, float(row.get("balance") or 0))
        except (TypeError, ValueError):
            continue
    pooled = sum(shards.values()) if shards else 0.0
    if math.isfinite(total):
        total = max(0.0, total)
    else:
        total = pooled if shards else float("nan")
    # A subaccount-scoped balance can report one shard while the breakdown
    # still lists cash sitting on the others. Orders can be funded from those.
    if shards and pooled > total + 1e-9:
        total = pooled
    return total, shards


def paying_balance(total: float, shards: dict[int, float], exchange_index: int | None) -> float:
    """Cash that can pay an order on this matching shard."""
    if not shards:
        return max(0.0, total)
    key = 0 if exchange_index is None else int(exchange_index)
    return max(0.0, float(shards.get(key, 0.0)))


def affordable_qty(ask: float, ask_size: float, bid_size: float, budget: float,
                   cap: int, coeff: float) -> int:
    """Largest whole size whose price plus taker fee fits in the paying cash."""
    if ask <= 0 or budget <= 0 or cap <= 0:
        return 0
    if not math.isfinite(ask_size) or not math.isfinite(bid_size):
        return 0
    spendable = max(0.0, float(budget) - 0.001)
    limit = min(
        int(cap),
        int(math.floor(ask_size)),
        int(math.floor(bid_size)),
        int(math.floor(spendable / ask)) if ask > 0 else 0,
    )
    while limit > 0:
        fee = estimated_taker_fee(limit, ask, coeff)
        if limit * ask + fee <= spendable + 1e-9:
            return limit
        limit -= 1
    return 0


def _exchange_index(market: dict[str, Any]) -> int | None:
    raw = market.get("exchange_index")
    if raw in (None, ""):
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def interpret_laya(result: dict[str, Any] | None, *, min_quick: float) -> dict[str, Any]:
    """Turn one Laya payload into a trade decision. Missing fields abstain."""
    answers = (result or {}).get("answers") or {}
    action = answers.get("scalp_action") or {}
    quick = answers.get("quick_exit") or {}
    choice = action.get("choice")
    try:
        confidence = float(action.get("answer_confidence", action.get("confidence")))
    except (TypeError, ValueError):
        confidence = float("nan")
    try:
        quick_exit = float(quick.get("noul"))
    except (TypeError, ValueError):
        quick_exit = float("nan")
    low = bool(action.get("low_confidence") or quick.get("low_confidence"))
    known = choice in {"buy_yes", "buy_no", "wait"}
    tradable = (
        choice in {"buy_yes", "buy_no"}
        and known
        and not low
        and math.isfinite(confidence)
        and math.isfinite(quick_exit)
        and quick_exit + 1e-12 >= min_quick
    )
    routing = (result or {}).get("routing") or {}
    return {
        "action": choice if known and not low else "wait",
        "confidence": confidence if math.isfinite(confidence) else None,
        "quick_exit": quick_exit if math.isfinite(quick_exit) else None,
        "low_confidence": low or not known,
        "tradable": tradable,
        "model": routing.get("model") or (result or {}).get("model"),
    }


@dataclass
class LayaConfig:
    min_confidence: float = 0.70
    min_quick: float = 0.55
    max_spread: float = 0.03
    max_hold_seconds: float = 15.0
    stop_move: float = 0.04
    max_contracts: int = 10
    max_positions: int = 4
    cash_fraction: float = 0.20
    reentry_seconds: float = 2.0
    min_seconds_left: float = 45.0
    fee_coeff: float = 0.07
    batch_size: int = 32
    pages_per_tick: int = 1
    paper_cash: float = 100.0
    status_path: str = "data/laya_status.json"

    @classmethod
    def from_env(cls) -> "LayaConfig":
        def f(name: str, default: float) -> float:
            raw = os.getenv(name)
            return float(raw) if raw not in (None, "") else default

        def i(name: str, default: int) -> int:
            raw = os.getenv(name)
            return int(raw) if raw not in (None, "") else default

        return cls(
            min_confidence=f("LAYA_MIN_CONFIDENCE", 0.70),
            min_quick=f("LAYA_MIN_QUICK", 0.55),
            max_spread=f("LAYA_MAX_SPREAD", 0.03),
            max_hold_seconds=f("LAYA_MAX_HOLD_SECONDS", 15.0),
            stop_move=f("LAYA_STOP_MOVE", 0.04),
            max_contracts=i("LAYA_MAX_CONTRACTS", 10),
            max_positions=i("LAYA_MAX_POSITIONS", 4),
            cash_fraction=f("LAYA_CASH_FRACTION", 0.20),
            reentry_seconds=f("LAYA_REENTRY_SECONDS", 2.0),
            fee_coeff=f("LAYA_FEE_COEFF", 0.07),
            batch_size=i("LAYA_BATCH_SIZE", 32),
            pages_per_tick=i("LAYA_PAGES_PER_TICK", 1),
            paper_cash=f("LAYA_PAPER_CASH", 100.0),
            status_path=os.getenv("LAYA_STATUS_PATH", "data/laya_status.json"),
        )


class LayaDecider:
    """One Router batch per call. The checkpoint stays loaded between sweeps."""

    def __init__(self, router: Any | None = None, config: LayaConfig | None = None):
        self.config = config or LayaConfig()
        self.router = router
        self.loaded = router is not None

    def load(self) -> None:
        if self.router is not None:
            self.loaded = True
            return
        from laya import Router

        device = os.getenv("LAYA_DEVICE") or None
        kwargs: dict[str, Any] = {"preload": True, "max_loaded": 2}
        if device:
            kwargs["device"] = device
        self.router = Router(**kwargs)
        self.loaded = True

    def decide(self, states: list[str]) -> list[dict[str, Any]]:
        if not states:
            return []
        if self.router is None:
            self.load()
        started = time.perf_counter()
        results = self.router.predict_batch(
            [{"state": text, "questions": SCALP_QUESTIONS} for text in states],
            batch_size=max(1, int(self.config.batch_size)),
            sort_by_length=True,
            min_confidence=float(self.config.min_confidence),
        )
        if not isinstance(results, list) or len(results) != len(states):
            raise RuntimeError(
                f"Laya returned {len(results) if isinstance(results, list) else 'no'} "
                f"answers for {len(states)} states"
            )
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        each = elapsed_ms / len(states)
        parsed = []
        for result in results:
            row = interpret_laya(result if isinstance(result, dict) else {}, min_quick=self.config.min_quick)
            row["latency_ms"] = each
            parsed.append(row)
        return parsed


def _side_prices(market: dict[str, Any]) -> dict[str, float] | None:
    yes_bid = _num(market.get("yes_bid_dollars"))
    yes_ask = _num(market.get("yes_ask_dollars"))
    no_bid = _num(market.get("no_bid_dollars"))
    no_ask = _num(market.get("no_ask_dollars"))
    if not math.isfinite(yes_ask) and math.isfinite(no_bid):
        yes_ask = 1.0 - no_bid
    if not math.isfinite(no_ask) and math.isfinite(yes_bid):
        no_ask = 1.0 - yes_bid
    if not math.isfinite(yes_bid) and math.isfinite(no_ask):
        yes_bid = 1.0 - no_ask
    if not math.isfinite(no_bid) and math.isfinite(yes_ask):
        no_bid = 1.0 - yes_ask
    prices = {"yes_bid": yes_bid, "yes_ask": yes_ask, "no_bid": no_bid, "no_ask": no_ask}
    if any(not math.isfinite(v) for v in prices.values()):
        return None
    return prices


def _listed_sizes(market: dict[str, Any], side: str) -> tuple[float, float]:
    """Use the complementary size when the listing only prints one side."""
    yes_ask = _num(market.get("yes_ask_size_fp"))
    yes_bid = _num(market.get("yes_bid_size_fp"))
    no_ask = _num(market.get("no_ask_size_fp"))
    no_bid = _num(market.get("no_bid_size_fp"))
    if not math.isfinite(no_ask):
        no_ask = yes_bid
    if not math.isfinite(no_bid):
        no_bid = yes_ask
    if not math.isfinite(yes_ask):
        yes_ask = no_bid
    if not math.isfinite(yes_bid):
        yes_bid = no_ask
    if side == "yes":
        return yes_ask, yes_bid
    return no_ask, no_bid


def screen_market(market: dict[str, Any], now: float, config: LayaConfig) -> tuple[dict[str, Any] | None, str]:
    """Listing-level gate. The live book is checked again before any order."""
    if str(market.get("market_type") or "binary") != "binary":
        return None, "not a binary contract"
    if market.get("is_provisional"):
        return None, "provisional market"
    if market.get("mve_selected_legs") or market.get("mve_collection_ticker"):
        return None, "combo contract"
    ticker = str(market.get("ticker") or "")
    title = str(market.get("title") or market.get("yes_sub_title") or "").strip()
    rules = str(market.get("rules_primary") or "").strip()
    if not ticker or not (title or rules):
        return None, "missing ticker or contract text"
    close = parse_time(market.get("close_time"))
    if close is None:
        return None, "missing close time"
    seconds_left = close - now
    if seconds_left < config.min_seconds_left:
        return None, "too close to contract close"
    prices = _side_prices(market)
    if prices is None:
        return None, "missing two-sided quote"
    sides = {}
    for side in ("yes", "no"):
        bid, ask = prices[f"{side}_bid"], prices[f"{side}_ask"]
        if not 0.01 <= bid <= ask <= 0.99:
            return None, "quote outside 1 cent to 99 cents"
        ask_size, bid_size = _listed_sizes(market, side)
        if not math.isfinite(ask_size) or ask_size < 0:
            ask_size = 0.0
        if not math.isfinite(bid_size) or bid_size < 0:
            bid_size = 0.0
        exit_bid = min_profitable_bid(ask, 1.0, config.fee_coeff)
        sides[side] = {
            "bid": bid, "ask": ask, "ask_size": ask_size, "bid_size": bid_size,
            "exit_bid": exit_bid,
            "lift": None if exit_bid is None else round(exit_bid - ask, 2),
        }
    if all(sides[side]["exit_bid"] is None for side in ("yes", "no")):
        return None, "no bid at or under 99 cents clears both fees"
    signature = tuple(_cents(prices[key]) for key in ("yes_bid", "yes_ask", "no_bid", "no_ask"))
    lift = min(side["lift"] for side in sides.values() if side["lift"] is not None)
    return {
        "ticker": ticker,
        "title": title[:180],
        "rules": rules[:500],
        "seconds_left": seconds_left,
        "sides": sides,
        "signature": signature,
        "lift": lift,
        "fee_coeff": config.fee_coeff,
        "yes_spread": round(prices["yes_ask"] - prices["yes_bid"], 4),
        "no_spread": round(prices["no_ask"] - prices["no_bid"], 4),
        "exchange_index": _exchange_index(market),
    }, ""


def state_text(row: dict[str, Any], config: LayaConfig) -> str:
    def named(side: str) -> str:
        exit_bid = row["sides"][side]["exit_bid"]
        book = row["sides"][side]
        if exit_bid is None:
            return f"{side.upper()} cannot clear both taker fees at any bid"
        return (
            f"{side.upper()} bid {book['bid']:.2f} ask {book['ask']:.2f} "
            f"size {book['ask_size']:.0f}; fee-positive exit bid {exit_bid:.2f}"
        )

    return (
        f"Kalshi binary {row['ticker']}. {row['title']}. Rules: {row['rules']}. "
        f"{named('yes')}. {named('no')}. "
        f"YES spread {row['yes_spread']:.2f}. NO spread {row['no_spread']:.2f}. "
        f"Seconds to close {row['seconds_left']:.0f}. "
        f"Hold window {config.max_hold_seconds:.0f}s. "
        f"Stop is {config.stop_move:.2f} below the entry ask. "
        f"Prefer wait when a spread is wider than {config.max_spread:.2f} and the fee-positive bid is unrealistic. "
        f"Buy only the side that can print its fee-positive bid before that stop. Otherwise wait."
    )


class LayaBookBot:
    def __init__(self, kalshi: Any, decider: Any | None = None, config: LayaConfig | None = None,
                 armed: bool | None = None):
        self.k = kalshi
        self.config = config or LayaConfig.from_env()
        self.decider = decider if decider is not None else LayaDecider(config=self.config)
        self.armed = bool(armed)
        self.positions: dict[str, dict[str, Any]] = {}
        self._seen: dict[str, tuple] = {}
        self._cooldown: dict[str, float] = {}
        self._awaiting_cash: set[str] = set()
        self._cash_token: tuple | None = None
        self._unpayable: set[int] = set()
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._exit_thread: threading.Thread | None = None
        self.last_error: str | None = None
        self.last_report: dict[str, Any] = {}
        self._cursor = ""

    def fetch_book(self) -> tuple[list[dict[str, Any]], int, bool]:
        """Read the next pages and keep the cursor for the following sweep."""
        rows: list[dict[str, Any]] = []
        pages = 0
        finished = False
        seen = {self._cursor}
        while pages < max(1, int(self.config.pages_per_tick)):
            page, cursor = self.k.market_page(cursor=self._cursor, limit=200, mve_filter="exclude")
            pages += 1
            rows.extend(page or [])
            if not cursor or cursor in seen:
                self._cursor = ""
                finished = True
                break
            seen.add(cursor)
            self._cursor = cursor
        return rows, pages, finished

    def _balances(self) -> tuple[float, dict[int, float]]:
        try:
            payload = self.k.get_balance()
        except Exception:
            if self.armed:
                raise
            return self.config.paper_cash, {}
        total, shards = account_balances(payload if isinstance(payload, dict) else {})
        if not math.isfinite(total):
            if self.armed:
                raise RuntimeError("Kalshi balance response has no dollar balance")
            return self.config.paper_cash, {}
        return total, shards

    def _fund_shard(self, exchange_index: int, needed: float, shards: dict[int, float]) -> None:
        """Move event cash onto the shard that will pay the order."""
        if needed <= 0 or not self.armed or not hasattr(self.k, "transfer_event_cash"):
            return
        have = paying_balance(0.0, shards, exchange_index)
        shortfall = needed - have
        if shortfall < 0.01:
            return
        sources = sorted(
            ((idx, bal) for idx, bal in shards.items() if idx != int(exchange_index) and bal > 0.02),
            key=lambda item: item[1],
            reverse=True,
        )
        for src, bal in sources:
            move = min(shortfall, max(0.0, bal - 0.01))
            if move < 0.01:
                continue
            try:
                self.k.transfer_event_cash(src, int(exchange_index), move)
            except Exception as exc:
                self.last_error = str(exc)
                return
            shards[src] = bal - move
            shards[int(exchange_index)] = shards.get(int(exchange_index), 0.0) + move
            shortfall -= move
            if shortfall < 0.01:
                return

    def tick(self, now: float | None = None) -> dict[str, Any]:
        now = time.time() if now is None else now
        markets, pages, sweep_done = self.fetch_book()
        total, shards = self._balances()
        token = (round(total, 4), tuple(sorted((idx, round(bal, 4)) for idx, bal in shards.items())))
        if token != self._cash_token:
            self._awaiting_cash.clear()
        self._cash_token = token
        self._unpayable.clear()
        reported_cash = round(total, 4)
        reported_shards = {str(idx): round(bal, 4) for idx, bal in sorted(shards.items())}
        rejected: dict[str, int] = {}
        fresh: list[dict[str, Any]] = []
        skipped_same = 0
        held = 0
        cooling = 0
        waiting_cash = 0
        with self._lock:
            open_tickers = set(self.positions)
        for market in markets:
            row, reason = screen_market(market, now, self.config)
            if row is None:
                rejected[reason] = rejected.get(reason, 0) + 1
                continue
            ticker = row["ticker"]
            if ticker in open_tickers:
                held += 1
                continue
            if self._cooldown.get(ticker, 0) > now:
                cooling += 1
                continue
            if ticker in self._awaiting_cash:
                waiting_cash += 1
                continue
            if self._seen.get(ticker) == row["signature"]:
                skipped_same += 1
                continue
            fresh.append(row)
        fresh.sort(key=lambda row: (row["lift"], row["ticker"]))
        texts = [state_text(row, self.config) for row in fresh]
        decisions = self.decider.decide(texts) if texts else []
        if len(decisions) != len(fresh):
            raise RuntimeError("decision batch length does not match the screened book")
        orders = []
        skipped_balance = 0
        for row, decision in zip(fresh, decisions):
            ticker = row["ticker"]
            if not decision.get("tradable"):
                self._seen[ticker] = row["signature"]
                self._awaiting_cash.discard(ticker)
                continue
            shard_key = 0 if row.get("exchange_index") is None else int(row["exchange_index"])
            blocked = shard_key in self._unpayable or (not shards and -1 in self._unpayable)
            if blocked or len(self.positions) >= self.config.max_positions:
                if blocked:
                    skipped_balance += 1
                    self._awaiting_cash.add(ticker)
                continue
            placed = self._enter(row, decision, total, shards, now)
            if placed:
                self._seen[ticker] = row["signature"]
                self._awaiting_cash.discard(ticker)
                orders.append(placed)
                spend = float(placed["spend"])
                total = max(0.0, total - spend)
                if shards:
                    paid = shard_key
                    shards[paid] = max(0.0, float(shards.get(paid, 0.0)) - spend)
                continue
            if shard_key in self._unpayable or (not shards and -1 in self._unpayable):
                skipped_balance += 1
                self._awaiting_cash.add(ticker)
                continue
            self._seen[ticker] = row["signature"]
            self._awaiting_cash.discard(ticker)
        report = {
            "mode": "laya_book",
            "armed": self.armed,
            "pages": pages,
            "markets": len(markets),
            "sweep_done": sweep_done,
            "cash": reported_cash,
            "shards": reported_shards,
            "screened_new": len(fresh),
            "skipped_unchanged_book": skipped_same,
            "skipped_open": held,
            "skipped_reentry": cooling,
            "skipped_balance": skipped_balance + waiting_cash,
            "laya_requests": len(fresh),
            "laya_batches": 1 if fresh else 0,
            "orders": orders,
            "open_positions": list(self.positions.values()),
            "rejected": rejected,
            "last_error": self.last_error,
            "note": (
                "Each tick reads the next market page, asks Laya about changed contracts, "
                "and resumes the cursor. The idle wait happens only after the book finishes. "
                "Exits sell the live bid and do not call the model. "
                "A buy is sent only when Laya names a side, that side still clears both taker fees, "
                "and the paying exchange shard can cover the cost."
            ),
        }
        self.last_report = report
        self.write_status(report)
        return report

    def _enter(self, row: dict[str, Any], decision: dict[str, Any], cash: float,
               shards: dict[int, float], now: float) -> dict[str, Any] | None:
        side = "yes" if decision["action"] == "buy_yes" else "no"
        if decision["action"] not in {"buy_yes", "buy_no"}:
            return None
        listed = row["sides"][side]
        if listed["exit_bid"] is None:
            return None
        live = self.k.top_of_book(row["ticker"])
        ask = _num(live.get(f"{side}_ask"))
        bid = _num(live.get(f"{side}_bid"))
        ask_size = _num(live.get(f"{side}_ask_size"), 0.0)
        bid_size = _num(live.get(f"{side}_bid_size"), 0.0)
        if not 0.01 <= bid <= ask <= 0.99:
            return None
        shard_key = 0 if row.get("exchange_index") is None else int(row["exchange_index"])
        risk = max(0.0, cash) * self.config.cash_fraction
        desired = affordable_qty(
            ask, ask_size, bid_size, risk, self.config.max_contracts, self.config.fee_coeff,
        )
        if desired < 1:
            return None
        entry_fee = estimated_taker_fee(desired, ask, self.config.fee_coeff)
        self._fund_shard(shard_key, desired * ask + entry_fee + 0.001, shards)
        budget = min(risk, paying_balance(cash, shards, row.get("exchange_index")))
        qty = affordable_qty(
            ask, ask_size, bid_size, budget, self.config.max_contracts, self.config.fee_coeff,
        )
        if qty < 1:
            if budget + 1e-9 < 0.011:
                self._unpayable.add(-1 if not shards else shard_key)
            return None
        exit_bid = min_profitable_bid(ask, qty, self.config.fee_coeff)
        if exit_bid is None:
            return None
        order_id = str(uuid.uuid4())
        spend = qty * ask + estimated_taker_fee(qty, ask, self.config.fee_coeff)
        record = {
            "ticker": row["ticker"],
            "side": side,
            "qty": qty,
            "entry_ask": ask,
            "exit_bid": exit_bid,
            "entry_ts": now,
            "fee_coeff": self.config.fee_coeff,
            "confidence": decision.get("confidence"),
            "quick_exit": decision.get("quick_exit"),
            "model": decision.get("model"),
            "client_order_id": order_id,
            "exchange_index": row.get("exchange_index"),
            "spend": round(spend, 4),
            "dry_run": not self.armed,
        }
        with self._lock:
            if row["ticker"] in self.positions or len(self.positions) >= self.config.max_positions:
                return None
            self.positions[row["ticker"]] = record
        if self.armed:
            try:
                record["exchange_order"] = self.k.buy_outcome(
                    row["ticker"], side, qty, ask, exchange_index=row.get("exchange_index"),
                )
            except Exception as exc:
                with self._lock:
                    current = self.positions.get(row["ticker"])
                    if current and current.get("client_order_id") == order_id:
                        del self.positions[row["ticker"]]
                self.last_error = str(exc)
                if "insufficient_balance" in str(exc):
                    self._unpayable.add(-1 if not shards else shard_key)
                return None
        return {k: v for k, v in record.items() if k != "exchange_order"}

    def exit_open_positions(self, now: float | None = None) -> list[dict[str, Any]]:
        """Sell at the current bid when it nets a profit, hits the stop, or the hold ends."""
        now = time.time() if now is None else now
        closed = []
        with self._lock:
            items = list(self.positions.values())
        for position in items:
            reason = self._exit_reason(position, now)
            if reason is None:
                continue
            if self._exit(position, reason, now):
                closed.append({"ticker": position["ticker"], "side": position["side"], "reason": reason,
                               "bid": position.get("_exit_bid")})
        return closed

    def _exit_reason(self, position: dict[str, Any], now: float) -> str | None:
        live = self.k.top_of_book(position["ticker"])
        bid = _num(live.get(f"{position['side']}_bid"))
        if not math.isfinite(bid) or not 0.01 <= bid <= 0.99:
            return None
        position["_exit_bid"] = bid
        net = round_trip_net(position["entry_ask"], bid, position["qty"], position["fee_coeff"])
        if net > 1e-9:
            return "book_profit"
        stop = max(0.01, round(position["entry_ask"] - self.config.stop_move, 2))
        if bid + 1e-9 <= stop:
            return "stop"
        if now - float(position["entry_ts"]) >= self.config.max_hold_seconds:
            return "hold_done"
        return None

    def _exit(self, position: dict[str, Any], reason: str, now: float) -> bool:
        bid = float(position.get("_exit_bid") or 0)
        if not 0.01 <= bid <= 0.99:
            return False
        if self.armed:
            self.k.sell_outcome(
                position["ticker"], position["side"], position["qty"], bid,
                exchange_index=position.get("exchange_index"),
            )
        with self._lock:
            current = self.positions.get(position["ticker"])
            if current is None or current.get("client_order_id") != position.get("client_order_id"):
                return False
            del self.positions[position["ticker"]]
        self._seen.pop(position["ticker"], None)
        self._cooldown[position["ticker"]] = now + self.config.reentry_seconds
        return True

    def write_status(self, report: dict[str, Any]) -> None:
        path = Path(self.config.status_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(path.suffix + ".tmp")
        temporary.write_text(json.dumps(report, default=str) + "\n")
        os.replace(temporary, path)

    def run_exits(self) -> None:
        while not self._stop.is_set():
            try:
                self.exit_open_positions()
            except Exception as exc:
                self.last_error = str(exc)
            self._stop.wait(0.1)

    def start_exits(self) -> None:
        if self._exit_thread and self._exit_thread.is_alive():
            return
        self._stop.clear()
        self._exit_thread = threading.Thread(target=self.run_exits, daemon=True, name="laya-exits")
        self._exit_thread.start()

    def stop(self) -> None:
        self._stop.set()
