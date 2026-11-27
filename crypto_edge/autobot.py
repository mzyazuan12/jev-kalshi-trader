from __future__ import annotations

import json
import math
import sqlite3
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, as_completed, wait
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import SETTINGS, Settings
from .engine import CryptoEngine, parse_time
from .risk import estimated_taker_fee
from .assets import SUPPORTED_ASSETS, asset_setting_key
from .opportunities import local_value_rows
from .swing_forecasts import SwingForecasts
from .jev_scout import scout_sides, execution_costs

UTC = timezone.utc


def now_ts() -> float:
    return time.time()


def iso(ts: float | None = None) -> str:
    return datetime.fromtimestamp(ts or now_ts(), UTC).isoformat()


@dataclass
class Candidate:
    ticker: str
    strategy: str
    event_ticker: str
    asset: str
    side: str
    threshold: float
    close_time: str | None
    seconds_to_close: float
    model_probability: float
    quant_probability: float
    jev_probability: float
    ask: float
    bid: float | None
    visible_depth: float
    robust_edge: float
    raw_edge: float
    spread: float | None
    setup_quality: float
    data_reliability: float
    adverse_move_risk: float
    regime: str | None
    snapshot_id: str
    price_source: str
    price_proxy: bool
    swing_probability: float | None = None
    swing_policy_id: str | None = None
    swing_target_move: float | None = None
    swing_stop_move: float | None = None
    swing_hold_seconds: float | None = None
    entry_reason: str = ""
    expected_net_usd: float = 0.0
    expected_net_per_minute: float = 0.0
    estimated_qty: int = 0
    expected_fill_probability: float = 1.0
    observed_exit_slippage: float = 0.0
    signal_source: str = "jev"
    price_target: float | None = None


class CryptoAutoTrader:
    """Real-money multi-asset Kalshi crypto executor with a hard capital ceiling.

    Jev creates a slow decision snapshot for a contract. Quantitative forecasts and
    executable prices update more frequently against that snapshot. This limits API
    spend and avoids pretending a semantic decision model is a millisecond price feed.
    """

    def __init__(self, engine: CryptoEngine | None = None, settings: Settings = SETTINGS):
        self.settings = settings
        self.engine = engine or CryptoEngine(settings)
        self.k = self.engine.k
        self.lock = threading.RLock()
        self._exit_locks_guard = threading.Lock()
        self._exit_locks: dict[int, threading.Lock] = {}
        self._jev_budget_lock = threading.Lock()
        self._jev_reservations: dict[int, float] = {}
        # Preparation can fan out across all tracked contracts, while actual
        # provider calls stay bounded.  This avoids turning a faster scan into a
        # burst of costly or rate-limited model requests.
        self._jev_semaphore = threading.BoundedSemaphore(max(1, int(settings.jev_parallelism)))
        self._fast_jev_semaphore = threading.BoundedSemaphore(max(1, int(settings.jev_fast_parallelism)))
        self._signal_lock = threading.Lock()
        self._pending_tickers: dict[str, float] = {}
        self._direct_deferred: dict[str, float] = {}
        self._last_book_signal: dict[str, tuple[float, ...]] = {}
        self._last_book_analysis_signal: dict[str, tuple[float, ...]] = {}
        self._last_signal_ts: dict[str, float] = {}
        self._last_cf_signal: dict[str, float] = {}
        self._exit_wakeup = threading.Event()
        self._forecast_thread: threading.Thread | None = None
        self._prefund_thread: threading.Thread | None = None
        self._shard_fund_lock = threading.Lock()
        self._execution_stats_cache: dict[tuple[str, str], tuple[float, tuple[float, float]]] = {}
        self._fill_reconcile_thread: threading.Thread | None = None
        self.scan_thread: threading.Thread | None = None
        self.thread: threading.Thread | None = None
        self.position_thread: threading.Thread | None = None
        self.stop_event = threading.Event()
        self.running = False
        self.entries_enabled = False
        self.session_started_ts: float | None = None
        self.next_discovery_ts = 0.0
        self.next_candidate_ts = 0.0
        self.last_discovery_ts: float | None = None
        self.last_candidate_ts: float | None = None
        self.last_error: str | None = None
        self.tracked_markets: list[dict[str, Any]] = []
        self.latest_candidates: list[dict[str, Any]] = []
        self.latest_decisions: list[dict[str, Any]] = []
        self.latest_analyses: dict[str, dict[str, Any]] = {}
        self.latest_scout: dict[str, Any] = {}
        self.discovery_counts: dict[str, Any] = {}
        self._balance_cache_value = 0.0
        self._balance_cache_ts = 0.0
        self._shard_balances: dict[int, float] = {}
        self._shard_fund_block_until = 0.0
        self._cooldown_logged: dict[str, float] = {}
        self.pipeline_stats: dict[str, Any] = {}
        self.position_stats: dict[str, Any] = {}
        self._init_db()
        self._ensure_defaults()
        self._apply_profit_profile_once()
        self._fast_stream_enabled = self.runtime()["profit_mode"] in {"fast_swing", "jev_direct", "price_only"}
        self._fast_initial_scan_due = True
        stream = getattr(self.engine, "market_stream", None)
        self.swing_forecasts = SwingForecasts(self._connect, stream,
                                               settings.kalshi_fee_coeff,
                                               settings.swing_slippage_reserve) if stream is not None else None
        if stream is not None and hasattr(stream, "set_update_callback"):
            stream.set_update_callback(self._on_market_update)
        reference = getattr(self.engine, "cf_stream", None)
        if reference is not None and hasattr(reference, "set_update_callback"):
            reference.set_update_callback(self._on_reference_update)

    # ------------------------------- DB -------------------------------
    @property
    def db_path(self) -> Path:
        path = Path(self.settings.db_path)
        if not path.is_absolute():
            path = Path(__file__).resolve().parent.parent / path
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def _connect(self):
        con = sqlite3.connect(self.db_path, timeout=15)
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("PRAGMA busy_timeout=15000")
        return con

    def _init_db(self):
        with self._connect() as con:
            con.executescript(
                """
                CREATE TABLE IF NOT EXISTS state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS runtime_settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS positions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ticker TEXT NOT NULL,
                    event_ticker TEXT NOT NULL,
                    asset TEXT NOT NULL,
                    side TEXT NOT NULL,
                    strategy TEXT NOT NULL DEFAULT 'settlement',
                    max_hold_seconds REAL,
                    qty REAL NOT NULL,
                    entry_price REAL NOT NULL,
                    entry_fee REAL NOT NULL,
                    entry_total REAL NOT NULL,
                    entry_ts REAL NOT NULL,
                    model_probability REAL NOT NULL,
                    quant_probability REAL NOT NULL,
                    jev_probability REAL NOT NULL,
                    robust_edge REAL NOT NULL,
                    snapshot_id TEXT,
                    order_id TEXT,
                    status TEXT NOT NULL DEFAULT 'open',
                    last_bid REAL,
                    last_mark_pnl REAL NOT NULL DEFAULT 0,
                    peak_mark_pnl REAL NOT NULL DEFAULT 0,
                    last_mark_ts REAL,
                    exit_price REAL,
                    exit_fee REAL,
                    exit_ts REAL,
                    exit_order_id TEXT,
                    realized_pnl REAL,
                    exit_reason TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_crypto_pos_status ON positions(status);
                CREATE INDEX IF NOT EXISTS idx_crypto_pos_ticker ON positions(ticker,status);
                CREATE TABLE IF NOT EXISTS model_cache (
                    ticker TEXT PRIMARY KEY,
                    created_ts REAL NOT NULL,
                    reference_price REAL NOT NULL,
                    snapshot_id TEXT,
                    jev_payload TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS jev_calls (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    ticker TEXT,
                    input_tokens INTEGER NOT NULL DEFAULT 0,
                    estimated_cost_usd REAL NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS journal (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    level TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    message TEXT NOT NULL,
                    data TEXT
                );
                """
            )
            # Lightweight forward migration for users replacing an older build while
            # keeping the same SQLite ledger.
            columns = {r[1] for r in con.execute("PRAGMA table_info(positions)").fetchall()}
            if "strategy" not in columns:
                con.execute("ALTER TABLE positions ADD COLUMN strategy TEXT NOT NULL DEFAULT 'settlement'")
            if "max_hold_seconds" not in columns:
                con.execute("ALTER TABLE positions ADD COLUMN max_hold_seconds REAL")
            if "entry_analysis" not in columns:
                con.execute("ALTER TABLE positions ADD COLUMN entry_analysis TEXT")
            for column in ("swing_target_price", "swing_stop_price"):
                if column not in columns:
                    con.execute(f"ALTER TABLE positions ADD COLUMN {column} REAL")
            if "price_target" not in columns:
                con.execute("ALTER TABLE positions ADD COLUMN price_target REAL")
            call_columns = {r[1] for r in con.execute("PRAGMA table_info(jev_calls)")}
            if "cost_source" not in call_columns:
                con.execute("ALTER TABLE jev_calls ADD COLUMN cost_source TEXT NOT NULL DEFAULT 'legacy_estimate'")
            con.execute("CREATE INDEX IF NOT EXISTS idx_jev_calls_ts ON jev_calls(ts)")
            con.execute("CREATE INDEX IF NOT EXISTS idx_jev_calls_ticker_ts ON jev_calls(ticker,ts)")
            SwingForecasts.ensure_schema(con)
            con.execute("""CREATE TABLE IF NOT EXISTS execution_samples (
                id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL,
                asset TEXT NOT NULL, ticker TEXT NOT NULL, side TEXT NOT NULL,
                action TEXT NOT NULL, requested_qty REAL NOT NULL,
                filled_qty REAL NOT NULL, quoted_price REAL NOT NULL,
                fill_price REAL, estimated_fee REAL, latency_seconds REAL NOT NULL,
                order_id TEXT, actual_fee REAL
            )""")
            sample_columns = {r[1] for r in con.execute("PRAGMA table_info(execution_samples)")}
            if "order_id" not in sample_columns:
                con.execute("ALTER TABLE execution_samples ADD COLUMN order_id TEXT")
            if "actual_fee" not in sample_columns:
                con.execute("ALTER TABLE execution_samples ADD COLUMN actual_fee REAL")
            con.execute("CREATE INDEX IF NOT EXISTS idx_execution_samples_asset ON execution_samples(asset,side,action,ts)")
            con.execute("CREATE INDEX IF NOT EXISTS idx_execution_samples_order ON execution_samples(order_id)")

    def _ensure_defaults(self):
        state_defaults = {
            "killed": "0",
            "kill_reason": "",
            "consecutive_losses": "0",
            "high_water_equity": "0",
            "session_baseline_allocation": "0",
            "session_pnl_offset": "0",
            "cost_controls_started_ts": str(now_ts()),
        }
        runtime_defaults = {
            "profit_mode": "standard",
            "allocation_mode": "usd",
            "allocation_value": "15.0",
            "max_trade_fraction": "0.40",
            "min_robust_edge": str(self.settings.min_robust_edge),
            "swing_enabled": "1" if self.settings.enable_swing_strategy else "0",
            "swing_min_edge": str(self.settings.swing_min_edge),
            "swing_min_probability": str(self.settings.swing_min_probability),
            "swing_target_move": str(self.settings.swing_target_move),
            "swing_stop_move": str(self.settings.swing_stop_move),
            "swing_max_hold_seconds": str(self.settings.swing_max_hold_seconds),
            "take_profit_pct": "0.14",
            "min_take_profit_usd": "0.05",
            "trailing_activation_pct": "0.09",
            "trailing_giveback_pct": "0.04",
            "stop_loss_pct": "0.22",
            "max_open_positions": "3",
            "max_contracts_per_order": "20",
            "price_contracts": "max",
            "session_loss_limit_pct": "0.15",
            "max_drawdown_pct": "0.12",
            "max_consecutive_losses": "3",
            "survival_min_trades": "10",
            "survival_require_positive": "1",
            "rolling_loss_kill_pct": "0.05",
            "exit_before_close_seconds": "20",
            "enable_btc": "1",
            "enable_eth": "1",
            "enable_threshold_markets": "1",
            "liquidate_on_kill": "0",
            # 0 means no cap. A positive number stops new Jev calls once that many
            # have been made in the window; the quant model still prices the contract.
            "jev_max_calls_hour": str(max(0, int(self.settings.jev_max_calls_hour))),
            "jev_max_calls_day": str(max(0, int(self.settings.jev_max_calls_day))),
            "jev_min_call_interval_seconds": str(self.settings.jev_min_call_interval_seconds),
            "jev_min_market_interval_seconds": str(self.settings.jev_min_market_interval_seconds),
            "jev_max_cost_day": str(self.settings.jev_max_cost_day),
            "jev_economy_mode": "1",
            "local_value_enabled": "0",
            "local_min_net_usd": "0.05",
            "local_min_edge": "0.06",
            "price_buy_max": "0.40",
            "price_sell_min": "0.55",
            "pot_kill_pct": "0.10",
        }
        runtime_defaults.update({asset_setting_key(asset): "1" for asset in SUPPORTED_ASSETS})
        with self._connect() as con:
            for k, v in state_defaults.items():
                con.execute("INSERT OR IGNORE INTO state(key,value) VALUES(?,?)", (k, v))
            for k, v in runtime_defaults.items():
                con.execute("INSERT OR IGNORE INTO runtime_settings(key,value) VALUES(?,?)", (k, v))

    def _apply_profit_profile_once(self):
        """Push the profit-seeking limits into the live database once.

        Existing rows are inserted with INSERT OR IGNORE, so a code default change
        never reaches a bot that has already been configured. This stamp updates
        the production ledger a single time and then leaves later UI edits alone.
        """
        if self._state_get("limits_profile") == "profit_v1":
            return
        live = Path(__file__).resolve().parent.parent / "data" / "crypto_autobot.sqlite3"
        try:
            if self.db_path.resolve() != live.resolve():
                return
        except OSError:
            return
        profile = {
            "allocation_mode": "usd",
            "allocation_value": "15",
            "max_trade_fraction": "0.40",
            "min_robust_edge": "0.020",
            "take_profit_pct": "0.14",
            "stop_loss_pct": "0.22",
            "trailing_activation_pct": "0.09",
            "trailing_giveback_pct": "0.04",
            "swing_enabled": "1",
            "swing_min_probability": "0.58",
            "swing_min_edge": "0.012",
            "swing_target_move": "0.12",
            "swing_stop_move": "0.05",
            "max_open_positions": "3",
            "max_contracts_per_order": "20",
            "enable_btc": "1",
            "enable_eth": "1",
            "enable_threshold_markets": "1",
        }
        profile.update({asset_setting_key(asset): "1" for asset in SUPPORTED_ASSETS})
        with self._connect() as con:
            for key, value in profile.items():
                con.execute(
                    "INSERT INTO runtime_settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (key, value),
                )
        self._state_set("limits_profile", "profit_v1")
        self._log("settings", "Applied profit-seeking live limits", profile)

    def _state_get(self, key: str, default: str = "") -> str:
        with self._connect() as con:
            row = con.execute("SELECT value FROM state WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default

    def _state_set(self, key: str, value: Any):
        with self._connect() as con:
            con.execute(
                "INSERT INTO state(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, str(value)),
            )

    def runtime(self) -> dict[str, Any]:
        with self._connect() as con:
            rows = con.execute("SELECT key,value FROM runtime_settings").fetchall()
        raw = {r["key"]: r["value"] for r in rows}
        numeric = {
            "allocation_value", "max_trade_fraction", "min_robust_edge", "take_profit_pct",
            "min_take_profit_usd", "trailing_activation_pct", "trailing_giveback_pct",
            "stop_loss_pct", "session_loss_limit_pct", "max_drawdown_pct",
            "rolling_loss_kill_pct", "exit_before_close_seconds", "swing_min_edge",
            "swing_min_probability", "swing_target_move", "swing_stop_move", "swing_max_hold_seconds",
            "jev_min_call_interval_seconds", "jev_min_market_interval_seconds", "jev_max_cost_day",
            "local_min_net_usd", "local_min_edge", "price_buy_max", "price_sell_min",
            "pot_kill_pct",
        }
        integers = {"max_open_positions", "max_contracts_per_order", "max_consecutive_losses", "survival_min_trades", "jev_max_calls_hour", "jev_max_calls_day"}
        booleans = {
            "survival_require_positive", "enable_threshold_markets", "liquidate_on_kill", "swing_enabled", "jev_economy_mode", "local_value_enabled",
            *(asset_setting_key(asset) for asset in SUPPORTED_ASSETS),
        }
        out: dict[str, Any] = {}
        for k, v in raw.items():
            if k in numeric:
                out[k] = float(v)
            elif k in integers:
                out[k] = int(float(v))
            elif k in booleans:
                out[k] = str(v).lower() in {"1", "true", "yes", "on"}
            else:
                out[k] = v
        if out.get("profit_mode") == "jev_direct":
            # Effective policy is fixed; legacy form values cannot override it.
            out.update(max_trade_fraction=.20, max_open_positions=1,
                       max_contracts_per_order=10, swing_enabled=True,
                       local_value_enabled=False, jev_economy_mode=True,
                       swing_target_move=.08, swing_stop_move=.04,
                       swing_max_hold_seconds=60,
                       trailing_activation_pct=.09, trailing_giveback_pct=.04,
                       stop_loss_pct=.22, liquidate_on_kill=False)
        elif out.get("profit_mode") == "price_only":
            out.update(max_open_positions=len(SUPPORTED_ASSETS),
                       swing_enabled=False, local_value_enabled=False,
                       stop_loss_pct=.22, exit_before_close_seconds=20,
                       liquidate_on_kill=False, enable_threshold_markets=True)
            if str(out.get("price_contracts") or "max").strip().lower() == "max":
                out["price_contracts"] = "max"
        return out

    def update_runtime(self, values: dict[str, Any], confirmation: str = "") -> dict[str, Any]:
        if confirmation.strip() != "APPLY LIVE SETTINGS":
            raise RuntimeError('Type exactly "APPLY LIVE SETTINGS" to update live bot limits.')
        allowed = set(self.runtime().keys())
        clean: dict[str, str] = {}
        for key, value in values.items():
            if key not in allowed:
                continue
            if key == "profit_mode":
                if value not in {"standard", "max_net", "fast_swing", "adaptive", "jev_direct", "price_only", "laya_book"}:
                    raise ValueError("profit_mode must be standard, max_net, fast_swing, adaptive, jev_direct, price_only or laya_book")
                clean[key] = value
            elif key == "price_contracts":
                text = str(value).strip().lower()
                if text == "max":
                    clean[key] = "max"
                else:
                    try:
                        count = int(text)
                    except (TypeError, ValueError):
                        raise ValueError("price_contracts must be a whole number or max")
                    if count < 1:
                        raise ValueError("price_contracts must be a whole number or max")
                    clean[key] = str(count)
            elif key == "allocation_mode":
                mode = str(value).lower()
                if mode not in {"usd", "percent"}:
                    raise ValueError("allocation_mode must be usd or percent")
                clean[key] = mode
            elif isinstance(self.runtime()[key], bool):
                clean[key] = "1" if bool(value) else "0"
            else:
                if key in {"jev_max_calls_hour", "jev_max_calls_day"}:
                    clean[key] = str(max(0, int(float(value))))
                else:
                    clean[key] = str(value)
        numeric_runtime = self.runtime()
        for key, value in clean.items():
            if isinstance(numeric_runtime[key], (int, float)) and not isinstance(numeric_runtime[key], bool):
                n = float(value)
                if not math.isfinite(n) or n < 0:
                    raise ValueError(f"{key} must be finite and nonnegative")
                if key in {"max_trade_fraction", "stop_loss_pct", "swing_target_move", "swing_stop_move"} and not 0 < n <= 1:
                    raise ValueError(f"{key} must be greater than 0 and at most 1")
                if key in {"swing_min_probability", "min_robust_edge", "swing_min_edge"} and n > 1:
                    raise ValueError(f"{key} must be at most 1")
                if key in {"price_buy_max", "price_sell_min"} and not 0 < n < 1:
                    raise ValueError(f"{key} must be between 0 and 1")
                if key == "pot_kill_pct" and not 0 < n <= 1:
                    raise ValueError("pot_kill_pct must be greater than 0 and at most 1")
        # Price Only no longer uses a buy ceiling or a sell target. Those stored
        # numbers stay in settings so older dashboards can still save them.
        with self._connect() as con:
            for k, v in clean.items():
                con.execute(
                    "INSERT INTO runtime_settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (k, v),
                )
        was_fast = self._fast_stream_enabled
        self._fast_stream_enabled = self.runtime()["profit_mode"] in {"fast_swing", "jev_direct", "price_only"}
        if self._fast_stream_enabled and not was_fast:
            self._fast_initial_scan_due = True
            self.next_candidate_ts = 0.0
        if "profit_mode" in clean:
            self.latest_candidates = []
            self.latest_decisions = []
            self.latest_analyses = {}
            self._fast_initial_scan_due = True
            self.next_candidate_ts = 0.0
        if self._fast_stream_enabled and self.running and self.entries_enabled:
            self._ensure_prefund_thread()
        self._log("settings", "Live crypto bot settings updated", clean)
        return self.runtime()

    def _log(self, kind: str, message: str, data: dict[str, Any] | None = None, level: str = "info"):
        payload = json.dumps(data, default=str) if data is not None else None
        with self._connect() as con:
            con.execute(
                "INSERT INTO journal(ts,level,kind,message,data) VALUES(?,?,?,?,?)",
                (now_ts(), level, kind, message, payload),
            )
        print(f"[crypto:{level}:{kind}] {message}")

    # ---------------------------- lifecycle ---------------------------
    @property
    def is_killed(self) -> bool:
        return self._state_get("killed", "0") == "1"

    @property
    def kill_reason(self) -> str:
        return self._state_get("kill_reason", "")

    def start(self, confirmation: str = "") -> dict[str, Any]:
        with self.lock:
            if self.is_killed:
                raise RuntimeError(f"Bot is killed: {self.kill_reason}. Reset it explicitly first.")
            if not self.settings.live_fully_armed:
                raise RuntimeError(
                    "Production crypto bot is not fully armed. Configure Kalshi credentials, "
                    "ENABLE_LIVE_TRADING=I_UNDERSTAND and AUTOBOT_ARM=I_ACCEPT_REAL_MONEY_RISK."
                )
            if confirmation.strip() != "START LIVE CRYPTO":
                raise RuntimeError('Type exactly "START LIVE CRYPTO" to enable real-money crypto automation.')
            self.entries_enabled = self.runtime()["profit_mode"] != "laya_book"
            if self._fast_stream_enabled:
                self._fast_initial_scan_due = True
            try:
                self.engine.start_live_feeds()
            except Exception as exc:
                self._log("feed", f"CF Benchmark WebSocket start warning: {exc}", level="warning")
            if not self.running:
                self.running = True
                self.stop_event.clear()
                self.session_started_ts = now_ts()
                self._state_set("session_started_ts", self.session_started_ts)
                allocation = self.allocated_capital()
                self._state_set("session_baseline_allocation", allocation)
                self._state_set("high_water_equity", allocation)
                self.thread = threading.Thread(target=self._run, daemon=True, name="jev-crypto-autopilot")
                self.thread.start()
            self._ensure_position_thread()
            self.next_discovery_ts = 0
            self.next_candidate_ts = 0
            self._log("lifecycle", "LIVE crypto autopilot started", {"allocation": self.allocated_capital()})
        return self.status()

    def resume_management(self):
        """Recover existing positions after restart without enabling new orders."""
        with self.lock:
            if self.running or not self._open_positions():
                return
            self.entries_enabled = False
            previous_start = self._state_get("session_started_ts", "")
            self.session_started_ts = float(previous_start) if previous_start else min(float(p["entry_ts"]) for p in self._open_positions())
            try:
                self.engine.start_live_feeds()
            except Exception as exc:
                self._log("feed", f"Feed resume warning: {exc}", level="warning")
            self.stop_event.clear()
            self.running = True
            self.thread = threading.Thread(target=self._run, daemon=True, name="jev-position-management")
            self.thread.start()
            self._ensure_position_thread()
            self._log("lifecycle", "Recovered existing position management; new entries remain paused")

    def pause_entries(self) -> dict[str, Any]:
        self.entries_enabled = False
        self._log("lifecycle", "New crypto entries paused; open positions remain managed")
        return self.status()

    def shutdown_engine(self) -> dict[str, Any]:
        if self._open_positions():
            raise RuntimeError("Cannot shut down the management loop while bot-managed positions are open. Pause entries or close positions first.")
        self.entries_enabled = False
        self.running = False
        self.stop_event.set()
        self._exit_wakeup.set()
        self._log("lifecycle", "Crypto bot engine stopped")
        return self.status()

    def kill(self, reason: str = "manual kill switch") -> dict[str, Any]:
        self._state_set("killed", "1")
        self._state_set("kill_reason", reason)
        self.entries_enabled = False
        self._log("kill", f"KILL SWITCH: {reason}", level="warning")
        if self.runtime().get("liquidate_on_kill"):
            self._liquidate_all("kill_switch")
        return self.status()

    def reset_kill(self, confirmation: str = "") -> dict[str, Any]:
        if confirmation.strip() != "RESET CRYPTO KILL":
            raise RuntimeError('Type exactly "RESET CRYPTO KILL" to clear the kill switch.')
        # Rebase so the loss that caused the kill cannot immediately re-kill.
        self._state_set("session_pnl_offset", self.pnl_summary()["session_pnl"])
        self._state_set("killed", "0")
        self._state_set("kill_reason", "")
        self._state_set("consecutive_losses", "0")
        if self.running:
            self.entries_enabled = True
        self._log("lifecycle", "Crypto kill switch reset; loss baseline restarted")
        return self.status()

    def _run(self):
        while not self.stop_event.is_set() and self.running:
            try:
                t = now_ts()
                if self.is_killed:
                    self.entries_enabled = False
                if self.runtime()["profit_mode"] == "laya_book":
                    self.entries_enabled = False
                    self.stop_event.wait(0.5)
                    continue
                scan_free = self.scan_thread is None or not self.scan_thread.is_alive()
                discovery_due = t >= self.next_discovery_ts
                scheduled_due = t >= self.next_candidate_ts
                with self._signal_lock:
                    if self.runtime()["profit_mode"] == "jev_direct":
                        for ticker, due in list(self._direct_deferred.items()):
                            if t >= due:
                                self._pending_tickers[ticker] = time.monotonic()
                                del self._direct_deferred[ticker]
                    else:
                        self._direct_deferred.clear()
                    stream_due = bool(self._pending_tickers) and self._fast_stream_enabled
                if scan_free and (discovery_due or scheduled_due or stream_due):
                    selected = None
                    if stream_due and not discovery_due and not scheduled_due:
                        with self._signal_lock:
                            selected = [key for key, _ in sorted(
                                self._pending_tickers.items(), key=lambda item: item[1], reverse=True
                            )[:4]]
                            for key in selected:
                                self._pending_tickers.pop(key, None)
                    self.scan_thread = threading.Thread(target=self._scan_cycle, args=(selected,),
                                                        daemon=True, name="jev-scan")
                    self.scan_thread.start()
                self._check_kill_conditions()
            except Exception as exc:
                self.last_error = str(exc)
                self._log("loop_error", str(exc), level="error")
                self.next_candidate_ts = max(self.next_candidate_ts, now_ts() + 5)
            self.stop_event.wait(0.1)
        self.running = False

    def _ensure_position_thread(self) -> None:
        if self.position_thread is not None and self.position_thread.is_alive():
            return
        self.position_thread = threading.Thread(
            target=self._position_run, daemon=True, name="jev-position-monitor"
        )
        self.position_thread.start()

    def _position_run(self):
        """Keep exits responsive even when discovery or modeling is slow.

        The live-book reads used by position checks are memory-backed whenever the
        sequence-checked WebSocket is healthy. Order submission remains rate-governed
        by the Kalshi client, but an unrelated scan can no longer delay an exit check.
        """
        while not self.stop_event.is_set() and self.running:
            started = time.perf_counter()
            try:
                self._monitor_positions()
                self.position_stats = {
                    "last_cycle_seconds": time.perf_counter() - started,
                    "last_check_ts": now_ts(),
                }
            except Exception as exc:
                self.last_error = str(exc)
                self._log("position_error", f"Position monitor: {exc}", level="error")
            interval = float(self.settings.position_poll_seconds)
            if self.runtime()["profit_mode"] in {"fast_swing", "adaptive", "jev_direct", "price_only"}:
                interval = min(interval, .25)
            self._exit_wakeup.wait(max(.10, interval))
            self._exit_wakeup.clear()

    def _on_market_update(self, ticker: str) -> None:
        """Coalesce live book changes without doing model work on the socket."""
        stream = getattr(self.engine, "market_stream", None)
        snap = stream.snapshot(ticker) if stream is not None else None
        if not snap or not snap.get("book_consistent"):
            return
        signature = tuple(float(snap.get(key) or 0.0) for key in
                          ("yes_bid", "yes_ask", "no_bid", "no_ask",
                           "yes_bid_size", "yes_ask_size"))
        now = time.monotonic()
        with self._signal_lock:
            previous = self._last_book_signal.get(ticker)
            self._last_book_signal[ticker] = signature
            changed_price = previous is None or any(abs(signature[i]-previous[i]) > 1e-9 for i in range(4))
            changed_depth = previous is not None and any(
                abs(signature[i]-previous[i]) >= max(2.0, previous[i]*.25) for i in (4, 5))
            if changed_price or changed_depth:
                self._exit_wakeup.set()
                if self.runtime()["profit_mode"] == "price_only":
                    if self.running and self.entries_enabled and changed_price:
                        # Coalesce without dropping the final update in a burst.
                        # The scan loop already bounds work to one active scan.
                        self._pending_tickers.setdefault(ticker, now)
                        self._last_signal_ts[ticker] = now
                    return
                analysis = self.latest_analyses.get(ticker) or {}
                last_action = str((analysis.get("jev") or {}).get("scalp_action") or "")
                # Depth alone changes fill capacity, not Jev's price-path answer.
                # After a negative WAIT, require a repricing large enough to
                # plausibly overcome the previous modeled loss. This avoids
                # buying thousands of near-identical opinions on book churn.
                required_move = .0099 if last_action.startswith("buy_") else .0199
                if last_action == "wait":
                    evs = [float(row["swing_ev"]) for row in
                           (analysis.get("eligibility") or {}).get("diagnostics", [])
                           if row.get("swing_ev") is not None]
                    if evs and max(evs) < 0:
                        required_move = max(.04, min(.12, -max(evs) + .02))
                baseline = self._last_book_analysis_signal.get(ticker)
                signal_price_move = baseline is None or any(
                    abs(signature[i]-baseline[i]) >= required_move - 1e-9
                    for i in range(4))
                if (self.running and self.entries_enabled and self._fast_stream_enabled
                        and changed_price and signal_price_move
                        and now-self._last_signal_ts.get(ticker, 0) >= .15):
                    self._pending_tickers[ticker] = now
                    self._last_signal_ts[ticker] = now
                    self._last_book_analysis_signal[ticker] = signature

    def _on_reference_update(self, asset: str, price: float) -> None:
        if not self.running or not self.entries_enabled or not self._fast_stream_enabled or self.runtime()["profit_mode"] == "price_only":
            return
        now = time.monotonic()
        with self._signal_lock:
            previous = self._last_cf_signal.get(asset)
            has_buy = any(row.get("asset") == asset
                          and str(((self.latest_analyses.get(str(row.get("ticker"))) or {}).get("jev") or {}).get("scalp_action") or "").startswith("buy_")
                          for row in self.tracked_markets)
            analyses = [self.latest_analyses.get(str(row.get("ticker"))) or {}
                        for row in self.tracked_markets if row.get("asset") == asset]
            def negative_wait_analysis(a: dict[str, Any]) -> bool:
                evs = [float(d["swing_ev"]) for d in
                       (a.get("eligibility") or {}).get("diagnostics", [])
                       if d.get("swing_ev") is not None]
                return (a.get("jev") or {}).get("scalp_action") == "wait" and bool(evs) and max(evs) < 0
            negative_wait = bool(analyses) and all(negative_wait_analysis(a) for a in analyses)
            threshold = .0002 if has_buy else (.001 if negative_wait else .0005)
            if previous is not None and previous > 0 and abs(price/previous-1) < threshold:
                return
            if now-self._last_signal_ts.get("cf:"+asset, 0) < .15:
                return
            self._last_cf_signal[asset] = price
            self._last_signal_ts["cf:"+asset] = now
            for row in self.tracked_markets:
                if row.get("asset") == asset and row.get("ticker"):
                    self._pending_tickers[str(row["ticker"])] = now

    def _ensure_forecast_thread(self) -> None:
        if self.swing_forecasts is None or (self._forecast_thread and self._forecast_thread.is_alive()):
            return
        self._forecast_thread = threading.Thread(target=self._forecast_run, daemon=True,
                                                 name="jev-forecast-labels")
        self._forecast_thread.start()

    def _forecast_run(self) -> None:
        while self.swing_forecasts is not None:
            try:
                self.swing_forecasts.resolve()
                if not self.swing_forecasts.summary().get("pending", 0):
                    return
            except Exception as exc:
                self._log("forecast_error", str(exc), level="warning")
            time.sleep(.25)

    def _scan_cycle(self, selected_tickers: list[str] | None = None):
        """One scan at a time, independent of time-critical exit monitoring."""
        try:
            fast_stream = self._fast_stream_enabled
            pending = []
            if selected_tickers is None:
                with self._signal_lock:
                    pending = list(self._pending_tickers)
                    self._pending_tickers.clear()
            new_tickers = []
            if now_ts() >= self.next_discovery_ts:
                old_tickers = {str(row.get("ticker")) for row in self.tracked_markets}
                self._discover_markets()
                new_tickers = [str(row["ticker"]) for row in self.tracked_markets
                               if row.get("ticker") and str(row["ticker"]) not in old_tickers]
                self.next_discovery_ts = now_ts() + max(10, self.settings.market_discovery_seconds)
            if self.entries_enabled and not self.is_killed:
                if fast_stream and not (self.runtime()["profit_mode"] == "price_only"
                                        and selected_tickers is None):
                    if self._fast_initial_scan_due:
                        self._refresh_candidates_and_maybe_enter()
                        self._fast_initial_scan_due = False
                    else:
                        targets = list(dict.fromkeys((selected_tickers or []) + pending + new_tickers))
                        if targets:
                            self._refresh_candidates_and_maybe_enter(selected_tickers=targets)
                else:
                    self._refresh_candidates_and_maybe_enter(selected_tickers=selected_tickers)
        except Exception as exc:
            self.last_error = str(exc)
            self._log("analysis_error", str(exc), level="warning")
        finally:
            fast = self.runtime()["profit_mode"] in {"fast_swing", "adaptive", "jev_direct", "price_only"}
            self.next_candidate_ts = (float("inf") if self._fast_stream_enabled and
                                      self.runtime()["profit_mode"] != "price_only" else
                                      now_ts() + (1.0 if fast else max(3, self.settings.candidate_refresh_seconds)))

    # ------------------------- account / allocation --------------------
    @staticmethod
    def _balance_fields(payload: dict[str, Any]) -> tuple[float, float]:
        def number(*keys, default=0.0):
            for key in keys:
                if payload.get(key) not in (None, ""):
                    try:
                        return float(payload[key])
                    except Exception:
                        pass
            return default
        cash = number("balance_dollars", default=float("nan"))
        if math.isnan(cash):
            # Legacy/non-fixed-point balance fields are integer cents. Never infer
            # units from magnitude: a 50-cent account balance must remain $0.50.
            cash = number("balance", default=0.0) / 100.0
        portfolio = number("portfolio_value_dollars", default=float("nan"))
        if math.isnan(portfolio):
            portfolio = number("portfolio_value", "payout", default=0.0) / 100.0
        return cash, portfolio

    def account_cash(self, force: bool = False) -> float:
        if not force and now_ts() - self._balance_cache_ts < 5.0:
            return self._balance_cache_value
        try:
            payload = self.k.get_balance()
            value = max(0.0, self._balance_fields(payload)[0])
            self._balance_cache_value = value
            self._balance_cache_ts = now_ts()
            self._shard_balances = self.k.shard_balances(payload) if hasattr(self.k, "shard_balances") else {}
            return value
        except Exception:
            return self._balance_cache_value

    def shard_cash(self, exchange_index: int, force: bool = False) -> float:
        """Cash that can actually pay an order on this Kalshi matching shard."""
        self.account_cash(force=force)
        if self._shard_balances:
            return max(0.0, float(self._shard_balances.get(int(exchange_index), 0.0)))
        return self._balance_cache_value

    def _qty_affordable(self, ask: float, cash: float, cap: int) -> int:
        if ask <= 0 or cash <= 0 or cap <= 0:
            return 0
        # A tenth of a cent covers fee rounding. A larger pad was rejecting a
        # 99¢ contract that the per-order cash could actually pay.
        spendable = max(0.0, float(cash) - 0.001)
        qty = min(int(cap), int(math.floor((spendable + 1e-9) / ask)))
        while qty > 0:
            fee = estimated_taker_fee(qty, ask, self.settings.kalshi_fee_coeff)
            if qty * ask + fee <= spendable + 1e-9:
                return qty
            qty -= 1
        return 0

    def _entry_budget(self) -> float:
        rt = self.runtime()
        allocation = self.allocated_capital()
        exposure = self.pnl_summary()["open_exposure"]
        remaining = max(0.0, allocation - exposure)
        if rt.get("profit_mode") == "price_only" and str(rt.get("price_contracts") or "max").lower() == "max":
            per_trade = allocation * 0.5
        elif rt.get("profit_mode") == "price_only":
            per_trade = remaining
        else:
            per_trade = allocation * max(0.01, min(1.0, float(rt["max_trade_fraction"])))
        return min(self.account_cash(), remaining, per_trade)

    def _order_contract_cap(self) -> int:
        """Price Only uses the contract field. max means as many as half the allotment can pay."""
        rt = self.runtime()
        if rt.get("profit_mode") == "price_only":
            raw = str(rt.get("price_contracts") or "max").strip().lower()
            if raw == "max":
                return 10000
            try:
                return max(1, int(float(raw)))
            except (TypeError, ValueError):
                return 10000
        return max(1, int(rt["max_contracts_per_order"]))

    def _fund_shard_for_entry(self, exchange_index: int, needed: float) -> None:
        """Move allotted cash onto the shard that will pay the order. Never moves more than the shortfall."""
        with self._shard_fund_lock:
            self._fund_shard_locked(exchange_index, needed)

    def _fund_shard_locked(self, exchange_index: int, needed: float) -> None:
        if needed <= 0 or now_ts() < self._shard_fund_block_until:
            return
        have = self.shard_cash(exchange_index, force=True)
        shortfall = needed - have
        if shortfall < 0.01:
            return
        sources = sorted(
            ((idx, bal) for idx, bal in self._shard_balances.items() if idx != int(exchange_index) and bal > 0.02),
            key=lambda item: item[1],
            reverse=True,
        )
        if not sources:
            return
        moved = False
        for src, bal in sources:
            if shortfall < 0.01:
                break
            move = min(shortfall, max(0.0, bal - 0.01))
            if move < 0.01:
                continue
            try:
                self.k.transfer_event_cash(src, exchange_index, move)
            except Exception as exc:
                self._shard_fund_block_until = now_ts() + 5
                self._log("transfer", f"Could not fund shard {exchange_index}: {exc}", level="warning")
                break
            self._shard_balances[src] = bal - move
            self._shard_balances[int(exchange_index)] = self._shard_balances.get(int(exchange_index), 0.0) + move
            shortfall -= move
            moved = True
            self._log(
                "transfer",
                f"Moved ${move:.2f} from shard {src} to shard {exchange_index} so the allotted order can clear",
            )
        if moved:
            time.sleep(0.4)

    def _prefund_active_shards(self) -> None:
        """Prepare available allocated cash before a time-sensitive signal."""
        try:
            if not self.running or not self.entries_enabled or not self._fast_stream_enabled:
                return
            rows = list(self.tracked_markets)
            shards = []
            for row in rows:
                raw = row.get("exchange_index")
                if raw is None:
                    continue
                idx = int(raw)
                if idx not in shards:
                    shards.append(idx)
            if not shards:
                return
            allocation = self.allocated_capital()
            per_trade = allocation * float(self.runtime()["max_trade_fraction"])
            target = min(per_trade, allocation / len(shards))
            for idx in shards:
                self._fund_shard_for_entry(idx, target)
        except Exception as exc:
            self._log("transfer", f"Background shard funding: {exc}", level="warning")

    def _ensure_prefund_thread(self) -> None:
        if self._prefund_thread and self._prefund_thread.is_alive():
            return
        self._prefund_thread = threading.Thread(target=self._prefund_active_shards,
                                               daemon=True, name="crypto-prefund")
        self._prefund_thread.start()

    def allocated_capital(self) -> float:
        cash = self.account_cash()
        capital = cash + sum(float(p["entry_total"]) for p in self._open_positions())
        rt = self.runtime()
        value = max(0.0, float(rt["allocation_value"]))
        if rt["allocation_mode"] == "percent":
            return capital * min(100.0, value) / 100.0
        return min(capital, value)

    def _open_positions(self) -> list[dict[str, Any]]:
        with self._connect() as con:
            rows = con.execute("SELECT * FROM positions WHERE status='open' ORDER BY entry_ts").fetchall()
        return [dict(r) for r in rows]

    def _closed_positions(self, since: float | None = None) -> list[dict[str, Any]]:
        sql = "SELECT * FROM positions WHERE status='closed'"
        params: tuple[Any, ...] = ()
        if since is not None:
            sql += " AND exit_ts>=?"
            params = (since,)
        sql += " ORDER BY exit_ts"
        with self._connect() as con:
            rows = con.execute(sql, params).fetchall()
        return [dict(r) for r in rows]

    def pnl_summary(self) -> dict[str, Any]:
        open_pos = self._open_positions()
        unrealized = sum(float(p.get("last_mark_pnl") or 0.0) for p in open_pos)
        day = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
        closed_today = self._closed_positions(day)
        realized_today = sum(float(p.get("realized_pnl") or 0.0) for p in closed_today)
        session_closed = self._closed_positions(self.session_started_ts) if self.session_started_ts else []
        session_realized = sum(float(p.get("realized_pnl") or 0.0) for p in session_closed)
        exposure = sum(float(p.get("entry_total") or 0.0) for p in open_pos)
        return {
            "unrealized": unrealized,
            "realized_today": realized_today,
            "daily_pnl": realized_today + unrealized,
            "session_realized": session_realized,
            "session_pnl": session_realized + unrealized,
            "open_exposure": exposure,
            "open_positions": len(open_pos),
            "closed_today": len(closed_today),
            "session_closed_trades": len(session_closed),
        }

    # ------------------------- Jev cache / budget ----------------------
    def _jev_budget(self) -> dict[str, Any]:
        t = now_ts()
        day = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
        with self._connect() as con:
            h = con.execute("SELECT COUNT(*) c,COALESCE(SUM(input_tokens),0) tok,COALESCE(SUM(estimated_cost_usd),0) cost FROM jev_calls WHERE ts>=?", (t-3600,)).fetchone()
            d = con.execute("SELECT COUNT(*) c,COALESCE(SUM(input_tokens),0) tok,COALESCE(SUM(estimated_cost_usd),0) cost FROM jev_calls WHERE ts>=?", (day,)).fetchone()
        rt = self.runtime()
        start = max(t-86400, float(self._state_get("cost_controls_started_ts", str(t))))
        with self._connect() as con:
            window = con.execute("SELECT COALESCE(SUM(estimated_cost_usd),0) cost, COUNT(*) n FROM jev_calls WHERE ts>=?", (start,)).fetchone()
            unconfirmed = con.execute("SELECT COUNT(*) n FROM jev_calls WHERE ts>=? AND cost_source NOT IN ('provider','token_estimate')", (start,)).fetchone()
            charges = con.execute("SELECT ts,estimated_cost_usd FROM jev_calls WHERE ts>=? ORDER BY ts", (start,)).fetchall()
        reserve = 32768 / 1_000_000 * self.settings.jev_est_cost_per_million_input
        exhausted = rt["jev_max_cost_day"] > 0 and float(window["cost"])+reserve > rt["jev_max_cost_day"]
        next_paid_ts = None
        if exhausted and rt["jev_max_cost_day"] >= reserve:
            remaining_cost = float(window["cost"])
            for charge in charges:
                remaining_cost -= float(charge["estimated_cost_usd"])
                if remaining_cost+reserve <= rt["jev_max_cost_day"]:
                    next_paid_ts = float(charge["ts"])+86400
                    break
        return {
            "budget_exhausted": exhausted, "next_budget_release_ts": next_paid_ts,
            "remaining_usd": max(0.0, rt["jev_max_cost_day"]-float(window["cost"])) if rt["jev_max_cost_day"] > 0 else None,
            "cost_24h": float(window["cost"]), "cost_window_started_ts": start,
            "max_cost_24h": float(rt["jev_max_cost_day"]),
            "unconfirmed_calls_24h": int(unconfirmed["n"]),
            "min_call_interval_seconds": rt["jev_min_call_interval_seconds"],
            "min_market_interval_seconds": rt["jev_min_market_interval_seconds"],
            "calls_hour": int(h["c"]), "tokens_hour": int(h["tok"]), "cost_hour": float(h["cost"]),
            "calls_day": int(d["c"]), "tokens_day": int(d["tok"]), "cost_day": float(d["cost"]),
            "max_calls_hour": int(rt.get("jev_max_calls_hour", self.settings.jev_max_calls_hour)),
            "max_calls_day": int(rt.get("jev_max_calls_day", self.settings.jev_max_calls_day)),
            "unlimited_hour": int(rt.get("jev_max_calls_hour", self.settings.jev_max_calls_hour)) <= 0,
            "unlimited_day": int(rt.get("jev_max_calls_day", self.settings.jev_max_calls_day)) <= 0,
        }

    def _can_call_jev(self) -> bool:
        b = self._jev_budget()
        hour_ok = b["max_calls_hour"] <= 0 or b["calls_hour"] < b["max_calls_hour"]
        day_ok = b["max_calls_day"] <= 0 or b["calls_day"] < b["max_calls_day"]
        reserve = 32768 / 1_000_000 * self.settings.jev_est_cost_per_million_input
        cost_ok = b["max_cost_24h"] <= 0 or b["cost_24h"] + reserve <= b["max_cost_24h"]
        return hour_ok and day_ok and cost_ok

    def _reserve_jev_call(self, ticker: str = "") -> int | None:
        """Persist attempts before I/O so errors/restarts cannot evade spending caps."""
        if self.runtime()["profit_mode"] == "price_only":
            return None
        # Conservative reservation at the configured 32K-token context ceiling.
        reserve = 32768 / 1_000_000 * self.settings.jev_est_cost_per_million_input
        with self._jev_budget_lock, self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            rt = self.runtime()
            if rt["profit_mode"] == "price_only":
                return None
            now = now_ts()
            start = max(now-86400, float(self._state_get("cost_controls_started_ts", str(now))))
            hour = con.execute("SELECT COUNT(*) FROM jev_calls WHERE ts>=?", (now-3600,)).fetchone()[0]
            day = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
            day_count = con.execute("SELECT COUNT(*) FROM jev_calls WHERE ts>=?", (day,)).fetchone()[0]
            cost = con.execute("SELECT COALESCE(SUM(estimated_cost_usd),0) FROM jev_calls WHERE ts>=?", (start,)).fetchone()[0]
            last = con.execute("SELECT MAX(ts) FROM jev_calls").fetchone()[0]
            market_last = con.execute("SELECT MAX(ts) FROM jev_calls WHERE ticker=?", (ticker,)).fetchone()[0]
            if (rt["jev_max_calls_hour"] > 0 and hour >= rt["jev_max_calls_hour"]
                    or rt["jev_max_calls_day"] > 0 and day_count >= rt["jev_max_calls_day"]
                    or rt["jev_max_cost_day"] > 0 and cost + reserve > rt["jev_max_cost_day"]
                    or (rt["profit_mode"] != "fast_swing" and last is not None
                        and now-last < rt["jev_min_call_interval_seconds"])
                    or (rt["profit_mode"] != "fast_swing" and market_last is not None
                        and now-market_last < rt["jev_min_market_interval_seconds"])):
                return None
            token = con.execute(
                "INSERT INTO jev_calls(ts,ticker,estimated_cost_usd,cost_source) VALUES(?,?,?,'reserved_or_unconfirmed')",
                (now,ticker,reserve)).lastrowid
            self._jev_reservations[token] = now
            return token

    def _release_jev_call(self, token: int | None):
        if token is not None:
            with self._jev_budget_lock:
                self._jev_reservations.pop(token, None)
        # Do not refund unknown/failed network requests: the provider may bill them.

    def _record_jev_call(self, ticker: str, jev: dict[str, Any], token: int | None = None):
        usage = jev.get("usage") or {}
        tokens = 0
        for key in ("input_tokens", "prompt_tokens", "tokens"):
            try:
                if usage.get(key) is not None:
                    tokens = max(0, int(usage[key])); break
            except (ValueError, TypeError):
                pass
        provider_cost = usage.get("cost")
        try:
            provider_cost = float(provider_cost) if provider_cost is not None else None
        except (ValueError, TypeError):
            provider_cost = None
        if provider_cost is not None and math.isfinite(provider_cost) and provider_cost >= 0:
            cost, source = provider_cost, "provider"
        elif tokens > 0:
            cost, source = tokens / 1_000_000 * self.settings.jev_est_cost_per_million_input, "token_estimate"
        else:
            cost, source = 32768 / 1_000_000 * self.settings.jev_est_cost_per_million_input, "reserved_or_unconfirmed"
        with self._connect() as con:
            if token is not None:
                con.execute("UPDATE jev_calls SET input_tokens=?,estimated_cost_usd=?,cost_source=? WHERE id=?",
                            (tokens,cost,source,token))
            else:
                con.execute("INSERT INTO jev_calls(ts,ticker,input_tokens,estimated_cost_usd,cost_source) VALUES(?,?,?,?,?)",
                            (now_ts(),ticker,tokens,cost,source))

    def _cache_get(self, ticker: str) -> dict[str, Any] | None:
        with self._connect() as con:
            row = con.execute("SELECT * FROM model_cache WHERE ticker=?", (ticker,)).fetchone()
        if not row:
            return None
        try:
            jev = json.loads(row["jev_payload"])
        except Exception:
            return None
        return {
            "created_ts": float(row["created_ts"]),
            "reference_price": float(row["reference_price"]),
            "snapshot_id": row["snapshot_id"],
            "jev": jev,
        }

    def _cache_put(self, ticker: str, analysis: dict[str, Any]):
        jev = analysis.get("jev") or {}
        with self._connect() as con:
            con.execute(
                "INSERT INTO model_cache(ticker,created_ts,reference_price,snapshot_id,jev_payload) VALUES(?,?,?,?,?) "
                "ON CONFLICT(ticker) DO UPDATE SET created_ts=excluded.created_ts,reference_price=excluded.reference_price,snapshot_id=excluded.snapshot_id,jev_payload=excluded.jev_payload",
                (ticker, float(jev.get("_input_ts") or now_ts()),
                 float(jev.get("_input_reference_price") or analysis["price"]["latest"]),
                 analysis.get("snapshot_id"), json.dumps(jev, default=str)),
            )

    @staticmethod
    def _quant_swing_probabilities(features: dict[str, Any]) -> tuple[float, float]:
        """Short-horizon YES/NO path odds from price, book, and trade drift.

        Used when the Jev hourly budget is full so a new 15-minute contract can
        still be traded. Empty features stay near a coin flip and fail the swing gate.
        """
        mom = float(features.get("return_60s_bps") or 0.0) / 20.0
        slope = float(features.get("short_slope_bps_per_sample") or 0.0) / 2.0
        book = float(features.get("kalshi_book_imbalance") or 0.0)
        trade = float(features.get("kalshi_trade_momentum") or 0.0) / 0.04
        directional = max(-2.0, min(2.0, 0.45 * mom + 0.25 * slope + 0.20 * book + 0.35 * trade))
        yes = 1.0 / (1.0 + math.exp(-1.1 * directional))
        yes = 0.15 + 0.70 * yes
        return yes, 1.0 - yes

    def _publish_quant_only(self, ticker: str, analysis: dict[str, Any]) -> dict[str, Any]:
        """Keep a quant snapshot when Jev cannot be called, instead of dropping the market."""
        features = analysis.get("features") or {}
        yes_p, no_p = self._quant_swing_probabilities(features)
        if yes_p >= no_p and yes_p >= 0.58:
            scalp = "buy_yes"
        elif no_p > yes_p and no_p >= 0.58:
            scalp = "buy_no"
        else:
            scalp = "wait"
        payload = {
            "_quant_only": True,
            "p_above": float(analysis.get("quant_p_above") or 0.5),
            "yes_swing_probability": yes_p,
            "no_swing_probability": no_p,
            "preferred_action": None,
            "scalp_action": scalp,
            "regime": "quant_only",
            "setup_quality": 2.0,
            "data_reliability": 2.2,
            "adverse_move_risk": 2.0,
        }
        price = dict(analysis.get("price") or {})
        if price.get("latest") in (None, ""):
            price["latest"] = float(analysis.get("threshold") or 0.0)
            analysis["price"] = price
        analysis["jev"] = payload
        analysis["jev_p_above"] = payload["p_above"]
        analysis["jev_weight_used"] = 0.0
        digest = dict(analysis.get("state_digest") or {})
        digest.update({
            "regime": "quant_only",
            "setup_quality": 2.0,
            "data_reliability": 2.2,
            "adverse_move_risk": 2.0,
            "preferred_action": None,
            "scalp_action": scalp,
            "yes_swing_probability": yes_p,
            "no_swing_probability": no_p,
        })
        analysis["state_digest"] = digest
        self._cache_put(ticker, analysis)
        self._log("model", f"Quant-only model {ticker}; paid Jev evaluation deferred by cost controls", {
            "yes_swing": yes_p, "no_swing": no_p, "quant": payload["p_above"],
        })
        return analysis

    def _analysis_with_cache(self, ticker: str, *, force_refresh: bool = False) -> dict[str, Any] | None:
        # Acquire capacity BEFORE collecting inputs: queued work must not send
        # an old snapshot with a newly minted input timestamp.
        semaphore = self._fast_jev_semaphore if self._fast_stream_enabled else self._jev_semaphore
        with semaphore:
            if force_refresh:
                return self._prepare_analysis(ticker, force_refresh=True)
            return self._prepare_analysis(ticker)

    def _prepare_analysis(self, ticker: str, *, force_refresh: bool = False) -> dict[str, Any] | None:
        rt = self.runtime()
        cache = self._cache_get(ticker)
        jev = dict((cache or {}).get("jev") or {})
        age = now_ts() - cache["created_ts"] if cache else float("inf")
        if jev:
            jev["_age_seconds"] = age
        local_enabled = rt["local_value_enabled"] and rt["profit_mode"] == "adaptive"
        base = self.engine.analyze(ticker, jev_override=None if local_enabled else jev or None,
                                   allow_jev=False, min_edge=rt["min_robust_edge"])
        if local_enabled:
            base["signal_source"] = "local_quant"
            base["execution_mode"] = rt["profit_mode"]
            if self._local_candidate(base) is not None:
                return base
            if self._jev_budget()["budget_exhausted"]:
                base["model_deferred"] = "Paid Jev budget exhausted; local value checks continue"
                return base
        # Fast Swing never buys a quote that cannot clear the basic live-book,
        # cash, and spread checks. Screen that before paying Jev even when the
        # optional economy preference is off.
        if rt["jev_economy_mode"] or rt["profit_mode"] in {"fast_swing", "jev_direct"}:
            blocker = self._paid_analysis_blocker(ticker, base)
            if blocker:
                base["model_deferred"] = blocker
                return base
        priority = getattr(self, "_paid_priority_ticker", None)
        if local_enabled and priority and ticker != priority:
            base["model_deferred"] = "Paid evaluation reserved for the highest-value screened market"
            return base
        snap = base.get("market") or {}
        policy = {
            "id": "configured",
            "horizon_seconds": min(60.0 if rt["profit_mode"] in {"fast_swing", "adaptive", "jev_direct"} else float("inf"), float(rt["swing_max_hold_seconds"]),
                                   max(1.0, float(base["seconds_to_expiry"]) - rt["exit_before_close_seconds"])),
            "target_move_probability_points": rt["swing_target_move"],
            "stop_move_probability_points": rt["swing_stop_move"],
        }
        policy_grid = [policy]
        if rt["profit_mode"] in {"fast_swing", "jev_direct"}:
            # All four horizons ask about an exit bid high enough to cover
            # rounded taker fees and the configured slippage reserve.
            fee_floor = 0.0
            for side in ("yes", "no"):
                ask = snap.get(f"{side}_ask")
                if ask is None:
                    continue
                ask = float(ask)
                entry_fee = estimated_taker_fee(1, ask, self.settings.kalshi_fee_coeff)
                exit_fee = estimated_taker_fee(1, min(.99, ask+.08), self.settings.kalshi_fee_coeff)
                fee_floor = max(fee_floor, entry_fee+exit_fee+self.settings.swing_slippage_reserve+.01)
            quick_target = max(.06, math.ceil(fee_floor*100)/100)
            available = max(1.0, float(base["seconds_to_expiry"]) - rt["exit_before_close_seconds"])
            policy = {**policy, "horizon_seconds": min(60.0, available),
                      "target_move_probability_points": max(float(rt["swing_target_move"]), quick_target)}
            policy_grid = [
                {"id": f"h{seconds}", "horizon_seconds": min(float(seconds), available),
                 "target_move_probability_points": quick_target,
                 "stop_move_probability_points": rt["swing_stop_move"]}
                for seconds in (10, 20, 30)
            ] + [policy]
        elif rt["profit_mode"] == "adaptive":
            available = max(1.0, float(base["seconds_to_expiry"]) - rt["exit_before_close_seconds"])
            policy_grid = [
                {"id": "quick", "horizon_seconds": min(30.0, available),
                 "target_move_probability_points": .06, "stop_move_probability_points": .03},
                policy,
                {"id": "breakout", "horizon_seconds": min(60.0, available),
                 "target_move_probability_points": .12, "stop_move_probability_points": .04},
            ]
        if rt["profit_mode"] == "jev_direct":
            # One concrete entry/exit question instead of four competing horizons.
            policy_grid = [policy]
        # Expiry itself changes probabilities even when spot is unchanged. Never
        # renew created_ts without an actual new model call.
        ttl = min(self.settings.model_ttl_seconds, 1.0 if rt["profit_mode"] in {"fast_swing", "adaptive", "jev_direct"} else (30 if rt["profit_mode"] == "max_net" else 60))
        move = abs(float(base["price"]["latest"]) / cache["reference_price"] - 1) * 10000 if cache and cache["reference_price"] > 0 else float("inf")
        quote_move = max(abs(float(snap.get(k) or 0) - float((jev.get("_quotes") or {}).get(k) or 0))
                         for k in ("yes_ask", "no_ask"))
        same_policy = all((jev.get("_swing_policy") or {}).get(k) == policy[k]
                          for k in ("target_move_probability_points", "stop_move_probability_points"))
        old_horizon = float((jev.get("_swing_policy") or {}).get("horizon_seconds") or 0)
        same_grid = (jev.get("_swing_policy_grid") or []) == policy_grid
        fresh = (cache and jev.get("_contract_version") == 6 and not jev.get("_quant_only")
                 and (rt["profit_mode"] != "jev_direct" or jev.get("_support_version") == 1)
                 and age < ttl and move < self.settings.model_refresh_move_bps
                 and quote_move < (.01 if rt["profit_mode"] in {"fast_swing", "adaptive", "jev_direct"} else .03) and same_policy
                 and same_grid and abs(old_horizon - policy["horizon_seconds"]) < 15)
        if fresh and not force_refresh:
            if local_enabled:
                base = self.engine.analyze(ticker, jev_override=jev, allow_jev=False,
                                           min_edge=rt["min_robust_edge"])
            base["execution_mode"] = rt["profit_mode"]
            return base
        state = dict(base["model_state"])
        state["swing_contract"] = policy
        state["swing_policies"] = policy_grid
        state["execution_objective"] = "Maximize expected net dollars after entry/exit fees; wait if no positive value."
        state["execution_mode"] = rt["profit_mode"]
        state["exit_slippage_reserve_per_contract"] = max(0.0, self.settings.swing_slippage_reserve)
        state["execution_friction"] = {
            side: {"entry_fee_one_contract": estimated_taker_fee(1, float(snap.get(f"{side}_ask") or .5), self.settings.kalshi_fee_coeff),
                   "target_bid": min(.99, float(snap.get(f"{side}_ask") or .5) + policy["target_move_probability_points"]),
                   "stop_bid": max(.01, float(snap.get(f"{side}_ask") or .5) - policy["stop_move_probability_points"])}
            for side in ("yes", "no")
        }
        state["execution_friction_grid"] = {
            p["id"]: {
                side: {
                    "entry_ask": float(snap.get(f"{side}_ask") or .5),
                    "target_bid": min(.99, float(snap.get(f"{side}_ask") or .5) + p["target_move_probability_points"]),
                    "stop_bid": max(.01, float(snap.get(f"{side}_ask") or .5) - p["stop_move_probability_points"]),
                    "horizon_seconds": p["horizon_seconds"],
                }
                for side in ("yes", "no")
            }
            for p in policy_grid
        }
        if rt["profit_mode"] == "jev_direct":
            budget = self._entry_budget()
            economics = {}
            for side in ("yes", "no"):
                ask = float(snap.get(side+"_ask") or 0)
                depth = min(float(snap.get(side+"_ask_size") or 0),
                            float(snap.get(side+"_bid_size") or 0))
                qty = self._qty_affordable(ask, budget, min(rt["max_contracts_per_order"], int(depth)))
                economics[side] = execution_costs(snap, side, qty,
                    self.settings.kalshi_fee_coeff, self.settings.swing_slippage_reserve,
                    policy["target_move_probability_points"], policy["stop_move_probability_points"])
            state["entry_verification"] = {
                "costs_by_side": economics,
                "scout": (self.latest_scout.get("markets") or {}).get(ticker),
                "selection_note": "Scout ranks observed historical upside, not forecast EV. Independently reject falling prices, shocks and weak evidence.",
                "recent_contract_quotes": self._contract_quote_points(ticker)[-60:],
                "shadow_outcome_counts": self.swing_forecasts.summary() if self.swing_forecasts else {},
                "calibration_note": "Counts alone do not demonstrate an edge. Code applies matching conservative calibration when available; otherwise forecasts remain unvalidated.",
                "unavailable_evidence": ["No live news or scheduled-catalyst feed; do not invent news or assume no event risk"],
                "decision_rule": "WAIT unless a specific side has a credible positive net path after both fees, spread, slippage, stop and timeout. Settlement probability is not target-hit probability.",
            }
        # Record both the model-call time and the timestamps of the actual
        # state supplied to Jev.  A fresh call timestamp alone says nothing
        # about a state that may have waited on data preparation.
        reservation = self._reserve_jev_call(ticker)
        if reservation is None:
            budget = self._jev_budget()
            base["model_deferred"] = ("Paid Jev budget exhausted; local value checks continue" if budget["budget_exhausted"]
                                      else "Paid Jev call deferred by call limits or refresh pacing")
            if not cache and not local_enabled:
                return self._publish_quant_only(ticker, base)
            return base
        input_ts = now_ts()
        call_started = input_ts
        try:
            jev = self.engine.jev.analyze(state)
            jev["_input_ts"] = input_ts
            jev["_input_reference_price"] = float(base["price"]["latest"])
            jev["_latency_seconds"] = now_ts() - call_started
            if rt["profit_mode"] == "jev_direct":
                jev["_support_version"] = 1
                jev["_entry_verification"] = state["entry_verification"]
            self._record_jev_call(ticker, jev, reservation)
        finally:
            self._release_jev_call(reservation)
        input_price = state.get("price_data") or {}
        input_snapshot = state.get("input_snapshot") or {}
        jev.update({"_contract_version": 6, "_swing_policy": policy, "_swing_policy_grid": policy_grid,
                    "_input_snapshot_id": base.get("snapshot_id"),
                    "_quotes": {k: snap.get(k) for k in (
                        "yes_ask", "yes_bid", "no_ask", "no_bid",
                        "yes_ask_size", "yes_bid_size", "no_ask_size", "no_bid_size",
                        "quote_rx_ns", "book_sequence", "book_generation")},
                    "_input_quote_exchange_ts_ms": snap.get("quote_exchange_ts_ms"),
                    "_input_quote_rx_ns": snap.get("quote_rx_ns"),
                    "_input_quote_event_age_ms": snap.get("quote_event_age_ms"),
                    "_input_market_snapshot_ts": input_snapshot.get("market_snapshot_ts"),
                    "_input_cf_snapshot_ts": input_snapshot.get("cf_snapshot_ts"),
                    "_input_cf_source_age_seconds": input_price.get("cf_source_age_seconds"),
                    "_input_cf_source_ts": input_price.get("cf_snapshot_ts")})
        stream = getattr(self.engine, "market_stream", None)
        if rt["profit_mode"] in {"fast_swing", "jev_direct"} and stream is not None:
            current_book = stream.snapshot(ticker) or {}
            quote_rx_ns = snap.get("quote_rx_ns")
            path_start = (float(quote_rx_ns)/1_000_000_000
                          if quote_rx_ns is not None else input_ts)
            intervening = stream.book_path(ticker, path_start, now_ts()) if hasattr(stream, "book_path") else []
            jev["_quote_changed_after_response"] = (
                not SwingForecasts._same_quote(jev["_quotes"], current_book)
                or current_book.get("book_generation") != jev["_quotes"].get("book_generation")
                or any(not SwingForecasts._same_quote(jev["_quotes"], point) for point in intervening)
            )
        result = self.engine.analyze(ticker, jev_override=jev, allow_jev=False, min_edge=rt["min_robust_edge"])
        result["execution_mode"] = rt["profit_mode"]
        # Keep the cheap, pre-call upside screen for the next scan's paid-call
        # ordering.  Re-analyzing after Jev otherwise discards it and makes
        # every market appear equally valuable to the cost scheduler.
        result["paid_evaluation_value"] = float(base.get("paid_evaluation_value") or 0.0)
        self._cache_put(ticker, result)
        if rt["profit_mode"] in {"fast_swing", "jev_direct"} and self.swing_forecasts is not None:
            if self.swing_forecasts.record(result):
                self._ensure_forecast_thread()
        self._log("model", f"Jev refreshed {ticker}", {"p_yes": result.get("jev_p_above")})
        return result

    def _paid_analysis_blocker(self, ticker: str, a: dict[str, Any]) -> str | None:
        """Cheap necessary entry conditions, never a replacement model forecast."""
        rt = self.runtime()
        if self._has_open_ticker(ticker):
            return "Already holding this contract; no new order submitted"
        positions = self._open_positions()
        if len(positions) >= rt["max_open_positions"]:
            return f"No capacity: position limit reached ({len(positions)}/{rt['max_open_positions']}); no order submitted"
        if self._entry_budget() <= 0:
            return "No capacity: capital limit leaves no entry budget; no order submitted"
        if self._loss_cooldown_active(ticker, str(a.get("event_ticker") or "")):
            return "Re-entry cooldown; no order submitted"
        if float(a.get("seconds_to_expiry") or 0) < self.settings.min_seconds_to_close:
            return "Too close to expiry for a new entry"
        price, snap = a.get("price") or {}, a.get("market") or {}
        if rt["profit_mode"] == "jev_direct":
            state = a.get("model_state") or {}
            if not state.get("contract_terms") or not state.get("settlement_rule"):
                return "Exact contract terms and settlement rules are required for Jev verification"
        if int(price.get("points") or 0) < self.settings.min_price_points:
            return "Insufficient reference history"
        fast = rt["profit_mode"] in {"adaptive", "fast_swing", "jev_direct"}
        if fast and (not price.get("exact_cf_live") or not price.get("cf_stream_connected")
                     or not snap.get("book_consistent") or snap.get("quote_source") != "kalshi_ws_orderbook"
                     or float(price.get("cf_stream_age_seconds") if price.get("cf_stream_age_seconds") is not None else 999) > 2
                     or not -1 <= float(price.get("cf_source_age_seconds") if price.get("cf_source_age_seconds") is not None else 999) <= 2
                     or float(snap.get("quote_event_age_ms") if snap.get("quote_event_age_ms") is not None else 99999) > 1000):
            return "Live inputs cannot pass entry freshness checks"
        budget = self._entry_budget()
        tradable = False
        best_value = 0.0
        for side in ("yes", "no"):
            ask, bid = snap.get(side+"_ask"), snap.get(side+"_bid")
            if ask is None or bid is None:
                continue
            ask, bid = float(ask), float(bid)
            spread_limit = .02+1e-9 if rt["profit_mode"] in {"fast_swing", "jev_direct"} else self.settings.max_spread
            if not self.settings.min_ask <= ask <= self.settings.max_ask or not 0 <= ask-bid <= spread_limit:
                continue
            cap = min(int(float(snap.get(side+"_ask_size") or 0)), rt["max_contracts_per_order"])
            qty = self._qty_affordable(ask, budget, cap)
            if qty >= 1:
                tradable = True
                fair = float(a.get("model_p_above") or .5)
                if side == "no":
                    fair = 1-fair
                observed_high = float((a.get("features") or {}).get(f"kalshi_{side}_60s_bid_high") or bid)
                possible_exit = min(.99, max(fair, observed_high))
                potential = qty*(possible_exit-ask-self.settings.swing_slippage_reserve-.03)-estimated_taker_fee(qty,ask,self.settings.kalshi_fee_coeff)-estimated_taker_fee(qty,possible_exit,self.settings.kalshi_fee_coeff)
                best_value = max(best_value, potential)
        a["paid_evaluation_value"] = best_value
        reserve = 32768 / 1_000_000 * self.settings.jev_est_cost_per_million_input
        if tradable:
            if rt["local_value_enabled"] and best_value < max(.05, 10*reserve):
                return "Screened upside after trading costs is too small to justify a paid evaluation"
            return None
        return "No affordable two-sided quote within the entry spread limits"

    # ---------------------------- discovery ----------------------------
    def _discover_markets(self):
        board = self.engine.discover()
        rows = board.get("markets") or []
        rt = self.runtime()
        enabled_assets = [asset for asset in SUPPORTED_ASSETS if rt.get(asset_setting_key(asset), True)]
        rows = [r for r in rows if r.get("asset") in enabled_assets]
        if not rt["enable_threshold_markets"]:
            rows = [r for r in rows if r["market_type"] == "15m"]

        strict_live = rt["profit_mode"] in {"fast_swing", "adaptive", "jev_direct", "price_only"}
        spread_cap = .02 + 1e-9 if strict_live else self.settings.max_spread

        def trackable(row: dict[str, Any]) -> bool:
            """True when a market can be modeled, even if it cannot be traded.

            Wide or incomplete books must still produce an explicit WAIT
            decision.  Filtering them out here made an enabled asset disappear
            from the decision board instead of explaining why it was rejected.
            """
            horizon_cap = (
                self.settings.fifteen_max_seconds_to_close
                if row.get("market_type") == "15m"
                else self.settings.threshold_max_seconds_to_close
            )
            if not self.settings.min_seconds_to_close <= float(row.get("seconds_to_close") or 0) <= horizon_cap:
                return False
            return any(
                row.get(f"{side}_ask") is not None
                and 0.0 <= float(row[f"{side}_ask"]) <= 1.0
                for side in ("yes", "no")
            )

        def usable(row: dict[str, Any]) -> bool:
            spread = row.get("spread")
            return (
                trackable(row)
                and spread is not None
                and 0 <= float(spread) <= spread_cap
                and any(
                    self.settings.min_ask <= float(row.get(f"{side}_ask") or 0) <= self.settings.max_ask
                    for side in ("yes", "no")
                )
            )

        modelable = [row for row in rows if trackable(row)]
        liquid = [row for row in rows if usable(row)]
        tracked: list[dict[str, Any]] = []
        seen: set[str] = set()

        # Guarantee one live 15-minute contract per enabled asset before adding
        # alternatives.  A temporarily wide book is retained for an explicit
        # WAIT decision; execution gates still prevent an order.
        for asset in enabled_assets:
            choices = [r for r in modelable if r["asset"] == asset and r["market_type"] == "15m"]
            if not choices:
                continue
            row = min(
                choices,
                key=lambda r: (
                    0 if r in liquid else 1,
                    -float(r.get("volume_24h") or 0),
                    float(r.get("spread") or 99),
                    float(r.get("seconds_to_close") or 0),
                ),
            )
            tracked.append(row)
            seen.add(str(row["ticker"]))

        # Use the remaining analysis budget for the most liquid threshold/range
        # opportunities across the whole portfolio instead of giving BTC/ETH an
        # automatic monopoly. Maximum-net may nominate up to three per asset.
        threshold_pool: list[dict[str, Any]] = []
        if rt["enable_threshold_markets"]:
            per_asset = 5 if rt["profit_mode"] in {"jev_direct", "price_only"} else (3 if rt["profit_mode"] == "max_net" else 1)
            hourly_source = modelable if rt["profit_mode"] == "price_only" else liquid
            for asset in enabled_assets:
                choices = [r for r in hourly_source if r["asset"] == asset and r["market_type"] != "15m"]
                choices.sort(key=lambda r: (
                    0 if rt["profit_mode"] == "price_only" and any(
                        float(r.get(f"{side}_ask") or 0) > 0.90 for side in ("yes", "no")
                    ) else 1,
                    int(rt["profit_mode"] == "jev_direct" and (r.get("contract_terms") or {}).get("strike_type") == "between"),
                    -float(r.get("volume_24h") or 0),
                    float(r.get("spread") or 99),
                    abs(float(r.get("yes_ask") or .5) - .5),
                    float(r.get("seconds_to_close") or 0),
                ))
                threshold_pool.extend(choices[:per_asset])
        threshold_pool.sort(key=lambda r: (
            -float(r.get("volume_24h") or 0),
            float(r.get("spread") or 99),
            float(r.get("seconds_to_close") or 0),
        ))
        analysis_limit = max(len(enabled_assets), int(self.settings.models_per_discovery_cycle))
        if rt["profit_mode"] in {"jev_direct", "price_only"}:
            # Subscription breadth does not increase paid-call concurrency.
            analysis_limit = max(analysis_limit, len(enabled_assets) * 6)
        for row in threshold_pool:
            ticker = str(row.get("ticker") or "")
            if not ticker or ticker in seen or len(tracked) >= analysis_limit:
                continue
            tracked.append(row)
            seen.add(ticker)
        self.tracked_markets = tracked
        if self._fast_stream_enabled and self.entries_enabled:
            self._ensure_prefund_thread()
        tickers = [str(r.get("ticker") or "") for r in tracked if r.get("ticker")]
        if hasattr(self.engine, "set_market_stream"):
            self.engine.set_market_stream(tickers)
            if rt["profit_mode"] in {"fast_swing", "adaptive", "jev_direct", "price_only"} and tickers and hasattr(self.engine, "wait_for_market_stream"):
                self.engine.wait_for_market_stream(tickers, 1.5)
        if rt["profit_mode"] in {"fast_swing", "adaptive", "jev_direct"} and tracked and hasattr(self.engine, "wait_for_reference_stream"):
            self.engine.wait_for_reference_stream(sorted({str(r.get("asset")) for r in tracked}), 6.0)
        self.discovery_counts = board.get("counts") or {}
        self.last_discovery_ts = now_ts()

    # ------------------------- candidate engine ------------------------
    def _local_candidate(self, a: dict[str, Any], qty_cap: int | None = None) -> Candidate | None:
        rt = self.runtime()
        rows = local_value_rows(
            a, now=now_ts(), budget=self._entry_budget(),
            max_qty=min(rt["max_contracts_per_order"], qty_cap if qty_cap is not None else rt["max_contracts_per_order"]),
            min_edge=max(.06, rt["min_robust_edge"], rt["local_min_edge"]), min_net=max(.05, rt["local_min_net_usd"]),
            fee_coeff=self.settings.kalshi_fee_coeff, slippage=self.settings.swing_slippage_reserve,
            min_ask=self.settings.min_ask, max_ask=self.settings.max_ask,
            min_seconds=self.settings.min_seconds_to_close,
            max_seconds=self.settings.fifteen_max_seconds_to_close if "15M" in a["ticker"] else self.settings.threshold_max_seconds_to_close)
        for row in rows:
            if not rt["local_value_enabled"] or rt["profit_mode"] != "adaptive":
                row["blockers"].append("Local value strategy is disabled")
            if self._has_open_ticker(a["ticker"]):
                row["blockers"].append("Already holding this contract")
            if len(self._open_positions()) >= rt["max_open_positions"]:
                row["blockers"].append("Portfolio position limit reached")
            if self._loss_cooldown_active(a["ticker"], a.get("event_ticker")):
                row["blockers"].append("Re-entry cooldown is active")
        eligible = [r for r in rows if not r["blockers"]]
        best = max(eligible, key=lambda r:r["expected_net"]) if eligible else None
        candidate = None
        if best:
            candidate = Candidate(
                ticker=a["ticker"], event_ticker=a["event_ticker"], asset=a["asset"],
                side=best["side"], strategy="settlement", signal_source="local_quant",
                threshold=float(a["threshold"]), close_time=a.get("close_time"), seconds_to_close=a["seconds_to_expiry"],
                model_probability=best["fair"], quant_probability=a["quant_p_above"] if best["side"] == "yes" else 1-a["quant_p_above"],
                jev_probability=0.0, ask=best["ask"], bid=best["bid"], visible_depth=best["depth"],
                robust_edge=best["net_edge"], raw_edge=best["fair"]-best["ask"], spread=best["ask"]-best["bid"],
                setup_quality=2.0, data_reliability=2.0, adverse_move_risk=2.0, regime="local_value_unvalidated",
                snapshot_id=a["snapshot_id"], price_source=a["price"]["source"], price_proxy=False,
                expected_net_usd=best["expected_net"], estimated_qty=best["qty"],
                entry_reason=f"LOCAL VALUE · no Jev charge · conservative modeled net ${best['expected_net']:.2f}; early profit exits enabled")
        a["local_value_rows"] = rows
        a["state_digest"] = {**(a.get("state_digest") or {}), "regime": "local_value_unvalidated"}
        a["eligibility"] = {
            "eligible": candidate is not None, "strategy": "settlement" if candidate else None,
            "side": candidate.side if candidate else None, "reason": candidate.entry_reason if candidate else None,
            "diagnostics": [{"side":r["side"], "ask":r["ask"], "model_probability":r["fair"],
                             "adjusted_edge":r["net_edge"], "settlement_ready":not r["blockers"],
                             "settlement_blockers":r["blockers"], "swing_ready":False,
                             "swing_blockers":[a.get("model_deferred") or "Local settlement model is not a Jev short-path forecast"]}
                            for r in rows]}
        return candidate

    def _candidate_from_analysis(self, a: dict[str, Any]) -> Candidate | None:
        """Turn an analysis into an executable candidate.

        Settlement modes can treat a Jev WAIT as soft evidence when price-aware
        value remains strong. Fast Swing requires an explicit Jev BUY plus positive
        net short-path value, using the executable book for the final order check.
        """
        if a.get("signal_source") == "local_quant":
            return self._local_candidate(a)
        rt = self.runtime()
        digest = a.get("state_digest") or {}
        setup = float(digest.get("setup_quality") if digest.get("setup_quality") is not None else 2.0)
        reliability = float(digest.get("data_reliability") if digest.get("data_reliability") is not None else 2.0)
        risk = float(digest.get("adverse_move_risk") if digest.get("adverse_move_risk") is not None else 2.0)
        market_type = str(a.get("market_type") or ("15m" if "15M" in str(a.get("series_ticker") or "").upper() else "threshold"))
        sec = float(a["seconds_to_expiry"])
        snap = a["market"]
        spread = snap.get("spread")
        price = a["price"]
        points = int(price.get("points") or 0)
        try:
            cf_live_age = float(price.get("cf_stream_age_seconds"))
        except (TypeError, ValueError):
            cf_live_age = float("inf")
        try:
            cf_source_age = float(price.get("cf_source_age_seconds"))
        except (TypeError, ValueError):
            cf_source_age = float("inf")
        payload = a.get("jev") or {}
        try:
            model_input_ts = float(payload.get("_input_ts"))
            cf_snapshot_ts = float(payload.get("_input_cf_snapshot_ts"))
            cf_snapshot_delay = model_input_ts - cf_snapshot_ts
            source_age_at_input = float(payload.get("_input_cf_source_age_seconds")) + max(0.0, cf_snapshot_delay)
        except (TypeError, ValueError):
            model_input_ts = 0.0
            cf_snapshot_delay = float("inf")
            source_age_at_input = float("inf")
        try:
            quote_age_at_input = float(payload.get("_input_quote_event_age_ms")) + max(
                0.0, model_input_ts - float(payload.get("_input_market_snapshot_ts"))
            ) * 1000.0
        except (TypeError, ValueError):
            quote_age_at_input = float("inf")
        preferred = str(digest.get("preferred_action") or "")
        scalp_action = str(digest.get("scalp_action") or "")

        hard: list[str] = []
        if a.get("model_deferred"):
            hard.append(str(a["model_deferred"]))
        if sec < self.settings.min_seconds_to_close:
            hard.append(f"only {sec:.0f}s remain")
        max_sec = self.settings.fifteen_max_seconds_to_close if market_type == "15m" else self.settings.threshold_max_seconds_to_close
        if sec > max_sec:
            hard.append(f"{market_type} horizon {sec/60:.1f}m exceeds {max_sec/60:.1f}m entry window")
        if float((a.get("features") or {}).get("last_sample_age_seconds", 0)) > 15:
            hard.append("reference price is more than 15 seconds old")
        if points < self.settings.min_price_points:
            hard.append(f"only {points} price points")
        if reliability < 0.75:
            hard.append(f"data reliability {reliability:.1f}/4 is too weak")
        if risk >= 4.0:
            hard.append(f"adverse-move risk {risk:.1f}/4 is extreme")
        if str(digest.get("regime") or "") == "shock":
            hard.append("Jev regime is shock")

        if rt["profit_mode"] in {"max_net", "fast_swing", "adaptive", "jev_direct"} and (
            not a.get("jev") or (a.get("jev") or {}).get("_quant_only")
        ):
            hard.append("Maximum net mode requires a real Jev decision")
        if rt["profit_mode"] == "adaptive":
            if bool(price.get("proxy")) or not bool(price.get("exact_cf_live")):
                hard.append("Adaptive mode requires the exact live CF RTI reference stream")
            elif not bool(price.get("cf_stream_connected")):
                hard.append("Adaptive mode requires an active CF RTI stream connection")
            elif cf_live_age > 2.0:
                hard.append("Adaptive mode requires CF RTI data newer than 2 seconds")
            elif not -1.0 <= cf_source_age <= 2.0:
                hard.append("Adaptive mode requires a current CF RTI source timestamp")
            elif not 0.0 <= cf_snapshot_delay <= 2.0 or not -1.0 <= source_age_at_input <= 2.0:
                hard.append("Adaptive mode requires a CF RTI snapshot no older than 2 seconds at Jev input")
            elif quote_age_at_input > 2000.0:
                hard.append("Adaptive mode requires a Kalshi quote snapshot newer than 2000 ms at Jev input")
            if snap.get("quote_source") != "kalshi_ws_orderbook" or not snap.get("book_consistent"):
                hard.append("Adaptive mode requires the sequence-checked Kalshi live book")
            quote_age = snap.get("quote_event_age_ms")
            if quote_age is None or float(quote_age) > 2000:
                hard.append("Adaptive mode requires a Kalshi quote event newer than 2000 ms")
        options: list[Candidate] = []
        diagnostics: list[dict[str, Any]] = []
        for side in ("yes", "no"):
            g = a[f"{side}_gate"]
            ask = snap.get(f"{side}_ask")
            bid = snap.get(f"{side}_bid")
            depth = float(snap.get(f"{side}_ask_size") or 0.0)
            side_blockers = list(hard)
            if rt["profit_mode"] == "jev_direct" and payload.get("_entry_verification"):
                verification = payload["_entry_verification"]
                if not (verification.get("costs_by_side") or {}).get(side):
                    side_blockers.append("Jev verifier has no executable cost estimate for this side")
                screened = next((s for s in (verification.get("scout") or {}).get("sides", [])
                                 if s.get("side") == side), None)
                if screened and screened.get("blockers"):
                    side_blockers.extend(screened["blockers"])
            if ask is None:
                side_blockers.append("no executable ask")
                diagnostics.append({"side": side, "blockers": side_blockers})
                continue
            ask = float(ask)
            if not (self.settings.min_ask <= ask <= self.settings.max_ask):
                side_blockers.append(f"ask {ask:.2f} outside {self.settings.min_ask:.2f}-{self.settings.max_ask:.2f}")
            if spread is not None and float(spread) > self.settings.max_spread:
                side_blockers.append(f"spread {float(spread):.2f} > {self.settings.max_spread:.2f}")
            if bid is None:
                side_blockers.append("no executable exit bid")
            bid_f = float(bid) if bid is not None else None
            if bid_f is not None and ask > 0:
                gap = ask - bid_f
                stop_room = ask * float(rt.get("stop_loss_pct") or 0.22)
                # The ETH churn bought 50¢ and the bid was already 42¢, so the 22% stop
                # fired on the spread itself and the bot bought the same contract again.
                if stop_room > 0 and gap >= stop_room * 0.50:
                    side_blockers.append(
                        f"bid {bid_f:.2f} is {gap:.2f} under the ask; that gap eats the stop"
                    )
            if depth < self.settings.min_visible_depth_contracts:
                side_blockers.append(f"visible depth {depth:g} < {self.settings.min_visible_depth_contracts:g}")

            model_p = float(a["model_p_above"])
            quant_p = float(a["quant_p_above"])
            jev_p = float(a["jev_p_above"] if a.get("jev_p_above") is not None else quant_p)
            if side == "no":
                model_p = 1.0 - model_p
                quant_p = 1.0 - quant_p
                jev_p = 1.0 - jev_p
            raw_edge = model_p - ask
            robust = g.get("robust_edge")
            robust = float(robust) if robust is not None else -999.0

            # Jev is a decision, not a decoration. A real snapshot must agree with the
            # side. Quant-only snapshots have no Jev action, so they stay on the edge gate.
            wanted = f"buy_{side}"
            quant_only = bool((a.get("jev") or {}).get("_quant_only"))
            action_penalty = 0.0
            if preferred == "wait":
                action_penalty = 0.0075
            elif preferred and preferred != wanted:
                action_penalty = 0.018
            risk_penalty = max(0.0, risk - 2.5) * 0.008
            adjusted = robust - action_penalty - risk_penalty

            settlement_blockers = list(side_blockers)
            if rt["profit_mode"] in {"fast_swing", "jev_direct"}:
                settlement_blockers.append("This mode uses short-path signals only")
            if adjusted < float(rt["min_robust_edge"]):
                settlement_blockers.append(
                    f"settlement edge {adjusted*100:.1f}pp < {float(rt['min_robust_edge'])*100:.1f}pp"
                )
            if not quant_only and preferred and preferred not in {wanted, "wait"}:
                settlement_blockers.append(f"Jev prefers {preferred.replace('_', ' ').upper()}")
            if not quant_only and preferred == "wait":
                wait_floor = max(float(rt["min_robust_edge"]) * 2.5, 0.06)
                if adjusted < wait_floor:
                    settlement_blockers.append(
                        f"Jev says WAIT and edge {adjusted*100:.1f}pp is below the {wait_floor*100:.1f}pp override"
                    )
            if not quant_only and jev_p - ask < 0.0:
                settlement_blockers.append(f"Jev fair {jev_p:.1%} is below the {ask:.0%} ask")
            if not quant_only and abs(quant_p - jev_p) > 0.25:
                settlement_blockers.append(f"Jev {jev_p:.0%} and quant {quant_p:.0%} disagree")
            # Only reject genuinely unusable evidence. Mixed/weak setups are already
            # penalized in the edge computation rather than silently blocking trades.
            if setup < 0.75:
                settlement_blockers.append(f"setup quality {setup:.1f}/4 is unusable")

            if not settlement_blockers:
                options.append(Candidate(
                    ticker=a["ticker"], strategy="settlement", event_ticker=a["event_ticker"],
                    asset=a["asset"], side=side, threshold=float(a["threshold"]),
                    close_time=a.get("close_time"), seconds_to_close=sec,
                    model_probability=model_p, quant_probability=quant_p, jev_probability=jev_p,
                    ask=ask, bid=float(bid) if bid is not None else None, visible_depth=depth,
                    robust_edge=adjusted, raw_edge=raw_edge,
                    spread=float(spread) if spread is not None else None,
                    setup_quality=setup, data_reliability=reliability, adverse_move_risk=risk,
                    regime=digest.get("regime"), snapshot_id=str(a["snapshot_id"]),
                    price_source=str(a["price"]["source"]), price_proxy=bool(a["price"]["proxy"]),
                    swing_probability=None,
                    entry_reason=f"settlement fair {model_p:.1%} vs ask {ask:.0%}; adjusted edge {adjusted:.1%}",
                ))

            # The fast path exits before settlement. Its barrier EV, executable
            # quotes, fees and Jev path judgment determine eligibility; a final
            # settlement probability is not a short-horizon price forecast.
            raw_policies = payload.get("_swing_policy_grid") or [dict(payload.get("_swing_policy") or {
                "id": "configured",
                "horizon_seconds": float(rt["swing_max_hold_seconds"]),
                "target_move_probability_points": float(rt["swing_target_move"]),
                "stop_move_probability_points": float(rt["swing_stop_move"]),
            })]
            probability_grid = digest.get("swing_probabilities") or payload.get("swing_probabilities") or {}
            outcome_grid = digest.get("swing_outcomes") or payload.get("swing_outcomes") or {}
            fee_cap = min(int(depth), int(rt["max_contracts_per_order"]))
            fee_qty = max(1, self._qty_affordable(ask, self._entry_budget(), fee_cap))
            policy_results: list[dict[str, Any]] = []
            for swing_policy in raw_policies:
                policy_id = str(swing_policy.get("id") or "configured")
                fallback_p = digest.get("yes_swing_probability") if side == "yes" else digest.get("no_swing_probability")
                try:
                    swing_p_i = float((probability_grid.get(policy_id) or {}).get(side, fallback_p))
                except Exception:
                    swing_p_i = 0.5
                outcome = dict((outcome_grid.get(policy_id) or {}).get(side) or {})
                target_i = float(swing_policy.get("target_move_probability_points") or rt["swing_target_move"])
                stop_i = float(swing_policy.get("stop_move_probability_points") or rt["swing_stop_move"])
                horizon_i = float(swing_policy.get("horizon_seconds") or rt["swing_max_hold_seconds"])
                exit_guess_i = min(0.99, ask + target_i)
                target_i = exit_guess_i - ask
                stop_i = min(stop_i, ask - 0.01)
                entry_fee_i = estimated_taker_fee(fee_qty, ask, self.settings.kalshi_fee_coeff) / fee_qty
                win_fee_i = estimated_taker_fee(fee_qty, exit_guess_i, self.settings.kalshi_fee_coeff) / fee_qty
                loss_fee_i = estimated_taker_fee(fee_qty, ask - stop_i, self.settings.kalshi_fee_coeff) / fee_qty
                # Jev now returns target/stop/timeout probabilities.  The previous
                # binary shortcut charged every timeout as a full stop and made the
                # policy optimizer structurally negative.  Keep a conservative
                # five-point haircut before calibration by transferring it from target to stop, while
                # valuing timeout at the currently executable bid.
                source = str(outcome.get("source") or "")
                if source == "jev_choice_distribution":
                    choice_target_p = max(0.0, float(outcome.get("target") or 0.0))
                    choice_stop_p = max(0.0, float(outcome.get("stop") or 0.0))
                    choice_timeout_p = max(0.0, float(outcome.get("timeout") or 0.0))
                    total_p = choice_target_p + choice_stop_p + choice_timeout_p
                    if total_p > 0:
                        choice_target_p, choice_stop_p, choice_timeout_p = (
                            choice_target_p/total_p, choice_stop_p/total_p, choice_timeout_p/total_p
                        )
                    # NOUL is the dedicated target-hit probability.  The choice
                    # distribution is used only to divide the remaining mass into
                    # stop versus timeout; this avoids taking the more optimistic
                    # answer when the two Jev questions disagree materially.
                    target_p = min(1.0, max(0.0, swing_p_i))
                    calibration = None
                    if rt["profit_mode"] in {"fast_swing", "jev_direct"} and self.swing_forecasts is not None:
                        calibration = self.swing_forecasts.calibration(
                            str(a["asset"]), str(digest.get("regime") or "unknown"),
                            side, policy_id,
                            horizon_i, target_p)
                        if calibration is not None:
                            target_p = min(target_p, calibration["target_lower"])
                    remaining_p = 1.0 - target_p
                    non_target_choice = choice_stop_p + choice_timeout_p
                    if non_target_choice > 0:
                        stop_share = choice_stop_p / non_target_choice
                        if calibration is not None:
                            stop_share = max(stop_share, calibration["stop_share"])
                        stop_p = remaining_p * stop_share
                        timeout_p = remaining_p * choice_timeout_p / non_target_choice
                        timeout_p = max(0.0, remaining_p-stop_p)
                    else:
                        stop_p, timeout_p = remaining_p, 0.0
                    haircut = min(target_p, 0.05 if (rt["profit_mode"] in {"fast_swing", "adaptive", "jev_direct"}
                                                    and calibration is None) else 0.0)
                    ev_probability = target_p - haircut
                    ev_stop_probability = stop_p + haircut
                    timeout_bid = max(0.01, min(0.99, bid_f if bid_f is not None else ask - float(spread or 0.02)))
                    if calibration is not None and calibration.get("timeout_bid_lower") is not None:
                        timeout_bid = min(timeout_bid, calibration["timeout_bid_lower"])
                    timeout_fee_i = estimated_taker_fee(fee_qty, timeout_bid, self.settings.kalshi_fee_coeff) / fee_qty
                    path_ev_i = (
                        ev_probability * (target_i - win_fee_i)
                        - ev_stop_probability * (stop_i + loss_fee_i)
                        + timeout_p * ((timeout_bid - ask) - timeout_fee_i)
                        - entry_fee_i
                    )
                else:
                    choice_target_p = swing_p_i
                    ev_probability = max(0.0, swing_p_i - (0.05 if rt["profit_mode"] in {"fast_swing", "adaptive", "jev_direct"} else 0.0))
                    ev_stop_probability = 1.0 - ev_probability
                    timeout_p = 0.0
                    timeout_bid = None
                    path_ev_i = (ev_probability * (target_i - win_fee_i)
                                 - ev_stop_probability * (stop_i + loss_fee_i) - entry_fee_i)
                # IOC entry caps the buy price; the future exit bid is uncertain.
                slippage_reserve = max(0.0, self.settings.swing_slippage_reserve)
                path_ev_i -= slippage_reserve
                policy_results.append({
                    "id": policy_id, "probability": target_p if source == "jev_choice_distribution" else swing_p_i,
                    "raw_probability": swing_p_i,
                    "calibration_samples": calibration["n"] if source == "jev_choice_distribution" and calibration else 0,
                    "ev_probability": ev_probability,
                    "choice_target_probability": choice_target_p,
                    "target_probability_disagreement": abs(float(choice_target_p) - float(swing_p_i)),
                    "stop_probability": ev_stop_probability, "timeout_probability": timeout_p,
                    "outcome_source": source or "binary_fallback", "timeout_bid": timeout_bid,
                    "target_move": target_i, "stop_move": stop_i, "horizon_seconds": horizon_i,
                    "path_ev": path_ev_i, "fee_qty": fee_qty,
                    "slippage_reserve": slippage_reserve,
                    "target_net_per_contract": target_i - entry_fee_i - win_fee_i - slippage_reserve,
                })
            # Fast modes optimize capital velocity, not only dollars per contract.
            # A 30-second path is preferred when its conservative EV per second is
            # better than a slower path; raw EV remains the tie-breaker.
            if rt["profit_mode"] in {"fast_swing", "adaptive", "jev_direct"}:
                chosen_policy = max(
                    policy_results,
                    key=lambda p: (
                        float(p["path_ev"]) / max(1.0, float(p["horizon_seconds"])),
                        float(p["path_ev"]),
                    ),
                )
            else:
                chosen_policy = max(policy_results, key=lambda p: p["path_ev"])
            swing_p = float(chosen_policy["probability"])
            path_ev = float(chosen_policy["path_ev"])
            target_move = float(chosen_policy["target_move"])
            stop_move = float(chosen_policy["stop_move"])
            swing_horizon = float(chosen_policy["horizon_seconds"])
            swing_blockers = list(side_blockers)
            if rt["profit_mode"] in {"fast_swing", "adaptive", "jev_direct"}:
                input_age = now_ts() - model_input_ts
                if not 0 <= input_age <= 2:
                    swing_blockers.append("Jev input is older than 2 seconds")
                if rt["profit_mode"] in {"fast_swing", "jev_direct"} and payload.get("_quote_changed_after_response"):
                    swing_blockers.append("Executable quote moved during Jev analysis")
                if scalp_action != wanted:
                    swing_blockers.append("Jev short-path decision is not BUY for this side")
                if spread is None or float(spread) > .02 + 1e-9:
                    swing_blockers.append("Short-path entry requires a spread at most 2 cents")
                if reliability < 2.5:
                    swing_blockers.append("Short-path entry needs reliable reference data")
                if bool(price.get("proxy")) or not bool(price.get("exact_cf_live")):
                    swing_blockers.append("Short-path entry requires the exact live CF RTI reference stream")
                elif not bool(price.get("cf_stream_connected")):
                    swing_blockers.append("Short-path entry requires an active CF RTI stream connection")
                elif cf_live_age > 2.0:
                    swing_blockers.append("Short-path entry requires CF RTI data newer than 2 seconds")
                elif not -1.0 <= cf_source_age <= 2.0:
                    swing_blockers.append("Short-path entry requires a current CF RTI source timestamp")
                elif not 0.0 <= cf_snapshot_delay <= 2.0 or not -1.0 <= source_age_at_input <= 2.0:
                    swing_blockers.append("Short-path entry requires a CF RTI snapshot no older than 2 seconds at Jev input")
                elif quote_age_at_input > 2000.0:
                    swing_blockers.append("Short-path entry requires a Kalshi quote snapshot newer than 2000 ms at Jev input")
                if snap.get("quote_source") != "kalshi_ws_orderbook" or not snap.get("book_consistent"):
                    swing_blockers.append("Short-path entry requires the sequence-checked Kalshi live book")
                original_ask = (payload.get("_quotes") or {}).get(f"{side}_ask")
                original_bid = (payload.get("_quotes") or {}).get(f"{side}_bid")
                if original_ask is None or abs(ask - float(original_ask)) >= .01 - 1e-9:
                    swing_blockers.append("Quote moved since Jev input; refresh required")
                if rt["profit_mode"] in {"fast_swing", "jev_direct"} and original_bid is not None and bid is not None and (
                    abs(float(bid)-float(original_bid)) >= .01-1e-9
                ):
                    swing_blockers.append("Exit bid moved since Jev input; refresh required")
                if swing_horizon > 60:
                    swing_blockers.append("Short-path entry needs a forecast horizon at most 60 seconds")
            if quant_only:
                swing_blockers.append("Swing entries require a real Jev path forecast")
            if not rt.get("swing_enabled", True):
                swing_blockers.append("swing strategy disabled")
            if spread is not None and float(spread) > self.settings.swing_max_spread:
                swing_blockers.append(f"swing spread {float(spread):.2f} > {self.settings.swing_max_spread:.2f}")
            if rt["profit_mode"] not in {"fast_swing", "jev_direct"} and swing_p < float(rt["swing_min_probability"]):
                swing_blockers.append(f"Jev path {swing_p:.1%} < {float(rt['swing_min_probability']):.1%}")
            if rt["profit_mode"] not in {"fast_swing", "adaptive", "jev_direct"} and raw_edge < float(rt["swing_min_edge"]):
                swing_blockers.append(f"fair-value cushion {raw_edge*100:.1f}pp < {float(rt['swing_min_edge'])*100:.1f}pp")
            if scalp_action and scalp_action not in {wanted, "wait"}:
                swing_blockers.append(f"Jev scalp action prefers {scalp_action.replace('_',' ').upper()}")
            if ask > 0.92 or ask < 0.05:
                swing_blockers.append("price too close to binary extreme for swing entry")

            if bid_f is not None and bid_f <= ask - stop_move:
                swing_blockers.append("executable bid already breaches swing stop")
            if rt["profit_mode"] == "adaptive" and path_ev < float(rt["swing_min_edge"]):
                swing_blockers.append(
                    f"Adaptive path EV {path_ev*100:.1f}¢/contract < {float(rt['swing_min_edge'])*100:.1f}¢ floor"
                )
            elif path_ev <= 0.0:
                swing_blockers.append(f"Path EV after fee estimate {path_ev*100:.1f}¢/contract <= 0")

            if not swing_blockers:
                swing_score = path_ev
                options.append(Candidate(
                    ticker=a["ticker"], strategy="swing", event_ticker=a["event_ticker"],
                    asset=a["asset"], side=side, threshold=float(a["threshold"]),
                    close_time=a.get("close_time"), seconds_to_close=sec,
                    model_probability=model_p, quant_probability=quant_p, jev_probability=jev_p,
                    ask=ask, bid=float(bid) if bid is not None else None, visible_depth=depth,
                    robust_edge=swing_score, raw_edge=raw_edge,
                    spread=float(spread) if spread is not None else None,
                    setup_quality=setup, data_reliability=reliability, adverse_move_risk=risk,
                    regime=digest.get("regime"), snapshot_id=str(a["snapshot_id"]),
                    price_source=str(a["price"]["source"]), price_proxy=bool(a["price"]["proxy"]),
                    swing_probability=swing_p, swing_policy_id=str(chosen_policy["id"]),
                    swing_target_move=target_move, swing_stop_move=stop_move,
                    swing_hold_seconds=swing_horizon,
                    entry_reason=(f"{str(chosen_policy['id']).title()} path p={swing_p:.1%}; "
                                  f"target +{target_move:.0%}, stop -{stop_move:.0%}, "
                                  f"fee/slippage-adjusted EV {path_ev*100:.1f}¢/contract"),
                ))

            diagnostics.append({
                "side": side,
                "ask": ask,
                "model_probability": model_p,
                "raw_edge": raw_edge,
                "robust_edge": robust,
                "adjusted_edge": adjusted,
                "swing_probability": swing_p,
                "swing_ev": path_ev,
                "swing_policy": chosen_policy,
                "swing_policies": policy_results,
                "settlement_blockers": settlement_blockers,
                "swing_blockers": swing_blockers,
                "settlement_ready": not settlement_blockers,
                "swing_ready": not swing_blockers,
            })

        # Price both sides at the affordable batch size before choosing one. This
        # lets a lower ask with slightly less edge per contract win when it produces
        # more modeled dollars with the same capital. Adaptive still prefers a
        # qualified short swing over settlement exposure.
        if rt["profit_mode"] in {"max_net", "fast_swing", "adaptive", "jev_direct"}:
            budget = self._entry_budget()
            for option in options:
                self._estimate_candidate_value(option, budget)
            if rt["profit_mode"] in {"fast_swing", "adaptive", "jev_direct"}:
                options.sort(
                    key=lambda c: (
                        int(rt["profit_mode"] == "adaptive" and c.strategy == "swing"),
                        *self._fast_rank_key(c),
                    ),
                    reverse=True,
                )
            else:
                options.sort(
                    key=lambda c: (c.expected_net_usd, c.robust_edge, -c.ask),
                    reverse=True,
                )
        else:
            options.sort(
                key=lambda c: (c.robust_edge, c.model_probability, c.visible_depth),
                reverse=True,
            )
        selected = options[0] if options else None
        a["eligibility"] = {
            "eligible": selected is not None,
            "strategy": selected.strategy if selected else None,
            "side": selected.side if selected else None,
            "reason": selected.entry_reason if selected else None,
            "diagnostics": diagnostics,
        }
        return selected

    def _decision_rows(
        self,
        analyses: dict[str, dict[str, Any]],
        candidates: list[Candidate],
    ) -> list[dict[str, Any]]:
        """Publish every ranked BUY/WAIT decision, not only submitted entries.

        An empty candidate list used to look like the engine had made no decision.
        These rows make the rejected side, score, and first causal blocker explicit.
        """
        mode = self.runtime()["profit_mode"]
        strategies = ("swing",) if mode in {"fast_swing", "jev_direct"} else ("settlement", "swing")
        executable = {(c.ticker, c.strategy, c.side): c for c in candidates}
        rows: list[dict[str, Any]] = []
        for ticker, analysis in analyses.items():
            eligibility = analysis.get("eligibility") or {}
            for diagnostic in eligibility.get("diagnostics") or []:
                side = str(diagnostic.get("side") or "")
                for strategy in strategies:
                    blockers = list(diagnostic.get(f"{strategy}_blockers") or [])
                    ready = bool(diagnostic.get(f"{strategy}_ready"))
                    score_key = "swing_ev" if strategy == "swing" else "adjusted_edge"
                    probability_key = "swing_probability" if strategy == "swing" else "model_probability"
                    score = diagnostic.get(score_key)
                    candidate = executable.get((ticker, strategy, side))
                    action = "buy" if candidate is not None else "wait"
                    if action == "buy":
                        reason = candidate.entry_reason
                    elif blockers:
                        # Show the economic/action blocker before refresh metadata;
                        # otherwise every negative WAIT looks like a pacing failure.
                        substantive = [b for b in blockers if
                                       "Path EV" in b or "path EV" in b
                                       or "decision is not BUY" in b]
                        reason = "; ".join(dict.fromkeys(substantive + blockers[:1]))
                    elif ready:
                        reason = "Another qualifying path has priority in this mode"
                    else:
                        reason = "No executable positive-value setup"
                    policy = diagnostic.get("swing_policy") or {}
                    rows.append({
                        "ticker": ticker,
                        "asset": analysis.get("asset"),
                        "title": analysis.get("title"),
                        "subtitle": analysis.get("subtitle"),
                        "market_type": analysis.get("market_type"),
                        "contract_terms": analysis.get("contract_terms"),
                        "threshold": analysis.get("threshold"),
                        "close_time": analysis.get("close_time"),
                        "strategy": strategy,
                        "signal_source": analysis.get("signal_source", "jev"),
                        "side": side,
                        "action": action,
                        "probability": diagnostic.get(probability_key),
                        "ask": diagnostic.get("ask"),
                        "score": score,
                        "seconds_to_close": analysis.get("seconds_to_expiry"),
                        "created_ts": analysis.get("created_ts"),
                        "reason": reason,
                        "blockers": blockers,
                        "ready_before_portfolio_rank": ready,
                        "expected_net_usd": candidate.expected_net_usd if candidate else None,
                        "expected_net_per_minute": candidate.expected_net_per_minute if candidate else None,
                        "estimated_qty": candidate.estimated_qty if candidate else 0,
                        "swing_policy_id": policy.get("id") if strategy == "swing" else None,
                        "swing_target_move": policy.get("target_move") if strategy == "swing" else None,
                        "swing_stop_move": policy.get("stop_move") if strategy == "swing" else None,
                        "swing_hold_seconds": policy.get("horizon_seconds") if strategy == "swing" else None,
                    })
        rows.sort(
            key=lambda row: (
                row["action"] == "buy",
                float(row["score"]) if row.get("score") is not None else -999.0,
            ),
            reverse=True,
        )
        return rows

    def _direct_ready_rows(self, rows, attempted):
        """Keep event-driven work through pacing without reusing an old signal."""
        if self._open_positions():
            return []
        rt, now = self.runtime(), now_ts()
        last_global = max(attempted.values(), default=0)
        ready = []
        tracked = {str(row["ticker"]) for row in self.tracked_markets}
        with self._signal_lock:
            self._direct_deferred = {k: v for k, v in self._direct_deferred.items() if k in tracked}
            for row in rows:
                ticker = str(row["ticker"])
                due = max(last_global + rt["jev_min_call_interval_seconds"],
                          attempted.get(ticker, 0) + rt["jev_min_market_interval_seconds"])
                if due <= now and not ready:
                    ready.append(row)
                    self._direct_deferred.pop(ticker, None)
                else:
                    # Only queued events are revisited, with freshly collected inputs.
                    self._direct_deferred[ticker] = max(due, now + max(.25, rt["jev_min_call_interval_seconds"]))
        return ready

    def _scout_direct_rows(self, rows):
        """Rank all tracked markets from memory before expensive input assembly."""
        stream = getattr(self.engine, "market_stream", None)
        reference = getattr(self.engine, "cf_stream", None)
        rt, now = self.runtime(), now_ts()
        report = {"created_ts": now, "markets": {}, "shortlist": [],
                  "score_meaning": "Observed upside after costs per second; not expected return"}
        ranked = []
        budget = self._entry_budget()
        for row in rows:
            ticker = str(row["ticker"])
            try:
                book = (stream.snapshot(ticker) or {}) if stream is not None else {}
                features = stream.quote_features(ticker) if stream is not None else {}
                ref = reference.meta(str(row.get("asset") or "")) if reference is not None else {}
                close = parse_time(row.get("close_time"))
                sides = scout_sides(book, features, ref, budget=budget,
                    max_qty=rt["max_contracts_per_order"], fee_coeff=self.settings.kalshi_fee_coeff,
                    slippage=self.settings.swing_slippage_reserve,
                    min_ask=self.settings.min_ask, max_ask=self.settings.max_ask,
                    seconds_left=close-now if close is not None else float("nan"),
                    min_seconds=self.settings.min_seconds_to_close)
                report["markets"][ticker] = {"sides": sides}
                eligible = [side for side in sides if not side["blockers"]]
                if eligible:
                    best = max(eligible, key=lambda side: side["score"])
                    ranked.append((best["score"], ticker, row))
            except Exception as exc:
                report["markets"][ticker] = {"blocker": f"Scout inputs unavailable: {exc}"}
        ranked.sort(key=lambda item: (-item[0], item[1]))
        selected = [item[2] for item in ranked[:2]]
        report["shortlist"] = [str(row["ticker"]) for row in selected]
        self.latest_scout = report
        return selected

    def _contract_quote_points(self, ticker: str) -> list[dict[str, Any]]:
        stream = getattr(self.engine, "market_stream", None)
        if stream is None or not hasattr(stream, "quote_points"):
            return []
        try:
            return list(stream.quote_points(str(ticker)) or [])
        except Exception:
            return []

    def _price_candidate(self, row: dict[str, Any], book: dict[str, Any], side: str,
                         budget: float) -> tuple[Candidate | None, str, float | None]:
        """Buy any ask above 90¢. No peak, dip, spread, depth, or history filter."""
        rt = self.runtime()
        ask = book.get(f"{side}_ask")
        if ask is None:
            return None, "Live ask unavailable", None
        try:
            ask = float(ask)
        except (TypeError, ValueError):
            return None, "Ask is not a live contract price", None
        try:
            bid = float(book.get(f"{side}_bid")) if book.get(f"{side}_bid") is not None else ask
        except (TypeError, ValueError):
            bid = ask
        remaining = (parse_time(row.get("close_time")) or 0) - now_ts()
        if not 0 < ask < 1:
            return None, "Ask is not a live contract price", None
        if ask <= 0.90:
            return None, "Ask is not above 90¢", None
        cap = self._order_contract_cap()
        affordable = self._qty_affordable(ask, budget, cap)
        if affordable < 1:
            return None, "Capital or shard cash cannot fund one contract", None
        reason = f"Buy at {ask * 100:.1f}¢; ask is above 90¢"
        candidate = Candidate(
            ticker=str(row["ticker"]), strategy="price_only",
            event_ticker=str(row.get("event_ticker") or ""), asset=str(row["asset"]),
            side=side, threshold=float(row.get("threshold") or 0),
            close_time=row.get("close_time"), seconds_to_close=remaining,
            model_probability=0, quant_probability=0, jev_probability=0,
            ask=ask, bid=bid, visible_depth=float(cap), robust_edge=1.0 - ask,
            raw_edge=1.0 - ask, spread=max(0.0, ask - bid), setup_quality=1,
            data_reliability=0, adverse_move_risk=0, regime=None,
            snapshot_id=f"price-{now_ts():.6f}", price_source="Kalshi live order book",
            price_proxy=False, entry_reason=reason,
            expected_net_usd=0, estimated_qty=int(affordable),
            signal_source="price_only", price_target=None,
        )
        return candidate, candidate.entry_reason, candidate.robust_edge

    def _refresh_price_candidates(self, *, allow_entries: bool, selected_tickers: list[str] | None):
        started = time.perf_counter()
        if not self.tracked_markets:
            self._discover_markets()
        selected = set(selected_tickers) if selected_tickers is not None else None
        if selected is not None:
            # Rolling price windows change even when a market's quote is quiet.
            # Refresh quiet markets alongside busy ones so they cannot starve.
            selected.update(str(row["ticker"]) for row in self.tracked_markets
                            if row.get("ticker") and now_ts() - float(
                                self.latest_analyses.get(str(row["ticker"]), {}).get("created_ts") or 0
                            ) >= 1.0)
        rows = [row for row in self.tracked_markets if row.get("ticker") and
                (selected is None or str(row["ticker"]) in selected)]
        candidates: list[Candidate] = []
        decisions: list[dict[str, Any]] = []
        analyses: dict[str, dict[str, Any]] = {}
        budget = self._entry_budget()
        open_positions = self._open_positions()
        open_tickers = {p["ticker"] for p in open_positions}
        position_limit = self.runtime()["max_open_positions"]
        for row in rows:
            ticker = str(row["ticker"])
            try:
                stream = getattr(self.engine, "market_stream", None)
                if stream is not None and hasattr(stream, "snapshot"):
                    book = stream.snapshot(ticker) or {}
                else:
                    book = self.k.top_of_book(ticker)
                diagnostics = []
                for side in ("yes", "no"):
                    candidate, reason, score = self._price_candidate(row, book, side, budget)
                    if candidate and ticker in open_tickers:
                        candidate, reason = None, "Already holding this contract; no order submitted"
                    elif candidate and len(open_positions) >= position_limit:
                        candidate, reason = None, f"Position limit reached ({len(open_positions)}/{position_limit}); no order submitted"
                    elif candidate and not self._risk_allows_entry(candidate):
                        candidate, reason = None, "Capital or risk limit prevents entry; no order submitted"
                    elif candidate and self._loss_cooldown_active(ticker, str(row.get("event_ticker") or "")):
                        candidate, reason = None, "Re-entry cooldown; no order submitted"
                    if candidate:
                        candidates.append(candidate)
                    diagnostic = {"side": side, "price_only_ready": candidate is not None,
                                  "price_only_blockers": [] if candidate else [reason],
                                  "price_only_score": score, "ask": book.get(f"{side}_ask")}
                    diagnostics.append(diagnostic)
                    decisions.append({
                        "ticker": ticker, "asset": row.get("asset"), "title": row.get("title"),
                        "subtitle": row.get("subtitle"), "market_type": row.get("market_type"),
                        "contract_terms": row.get("contract_terms"), "threshold": row.get("threshold"),
                        "close_time": row.get("close_time"), "strategy": "price_only",
                        "signal_source": "price_only", "side": side,
                        "action": "buy" if candidate else "wait", "probability": None,
                        "ask": book.get(f"{side}_ask"), "score": score,
                        "seconds_to_close": (parse_time(row.get("close_time")) or 0) - now_ts(),
                        "created_ts": now_ts(), "reason": reason,
                        "blockers": [] if candidate else [reason],
                        "expected_net_usd": candidate.expected_net_usd if candidate else None,
                        "estimated_qty": candidate.estimated_qty if candidate else 0,
                    })
                analyses[ticker] = {**row, "ticker": ticker, "asset": row.get("asset"),
                    "execution_mode": "price_only", "signal_source": "price_only",
                    "created_ts": now_ts(), "seconds_to_expiry": (parse_time(row.get("close_time")) or 0)-now_ts(),
                    "market": book, "price": {"source": "Kalshi live order book", "note": "Contract prices only; no Jev or price forecast"},
                    "eligibility": {"eligible": any(d["price_only_ready"] for d in diagnostics),
                                    "strategy": "price_only", "diagnostics": diagnostics}}
            except Exception as exc:
                self._log("price_scan_error", f"{ticker}: {exc}", level="warning")
        # The target gain is conditional on a future bid; it is not an
        # expected return or a modeled time-to-profit estimate.
        candidates.sort(key=lambda c: (c.robust_edge, c.seconds_to_close,
                                       c.expected_net_usd, -c.ask), reverse=True)
        decisions.sort(key=lambda d: (d["action"] == "buy", d["score"] if d["score"] is not None else -999), reverse=True)
        self.latest_candidates = [asdict(c) for c in candidates]
        if selected is None:
            self.latest_decisions, self.latest_analyses = decisions, analyses
        else:
            self.latest_decisions = [d for d in self.latest_decisions if d.get("ticker") not in selected] + decisions
            self.latest_analyses = {**self.latest_analyses, **analyses}
        self.last_candidate_ts = now_ts()
        self.pipeline_stats = {"phase": "idle", "completed": len(analyses), "total": len(rows),
                               "cycle_seconds": time.perf_counter()-started, "local_candidates": len(candidates),
                               "paid_candidates": 0, "last_model_latency_seconds": None}
        if allow_entries and self.entries_enabled and not self.is_killed:
            self._enter_price_only_batch(candidates)

    def _refresh_candidates_and_maybe_enter(self, *, allow_entries: bool = True,
                                            selected_tickers: list[str] | None = None):
        if self.runtime()["profit_mode"] == "price_only":
            self._refresh_price_candidates(allow_entries=allow_entries, selected_tickers=selected_tickers)
            return
        cycle_started = time.perf_counter()
        streaming_entries = self.runtime()["profit_mode"] in {"adaptive", "fast_swing", "jev_direct"}
        self.pipeline_stats = {"phase": "modeling", "completed": 0, "started_ts": now_ts()}
        if not self.tracked_markets:
            self._discover_markets()
        all_candidates: list[Candidate] = []
        analyses: dict[str, dict[str, Any]] = {}
        new_models = 0
        rows = [row for row in list(self.tracked_markets) if row.get("ticker")]
        if selected_tickers is not None and self.runtime()["profit_mode"] != "jev_direct":
            selected = set(selected_tickers)
            rows = [row for row in rows if str(row["ticker"]) in selected]
        with self._connect() as con:
            attempted = dict(con.execute("SELECT ticker,MAX(ts) FROM jev_calls GROUP BY ticker").fetchall())
        def priority(row):
            previous = self.latest_analyses.get(str(row["ticker"])) or {}
            value = float(previous.get("paid_evaluation_value") or 0) if now_ts()-float(previous.get("created_ts") or 0) < 10 else 0
            prior_candidate = next(
                (c for c in self.latest_candidates if c.get("ticker") == str(row["ticker"])),
                None,
            ) or {}
            velocity = float(prior_candidate.get("expected_net_per_minute") or 0.0)
            # Fresh screened value first, then the fastest modeled return, then
            # rotate paid evaluations fairly across otherwise-equal markets.
            return (-value, -velocity, attempted.get(str(row["ticker"]), 0))
        rows.sort(key=priority)
        if self.runtime()["profit_mode"] == "jev_direct":
            rows = ([] if self._open_positions() else
                    self._direct_ready_rows(self._scout_direct_rows(rows), attempted))
        self._paid_priority_ticker = (
            str(rows[0]["ticker"])
            if rows and self.runtime()["profit_mode"] in {"adaptive", "fast_swing", "jev_direct"}
            else None
        )
        worker_count = min(12, max(1, int(self.settings.analysis_workers)), len(rows)) if rows else 1
        results: dict[str, tuple[dict[str, Any] | None, bool, Exception | None]] = {}

        def analyze_one(ticker: str):
            had_cache = self._cache_get(ticker) is not None
            if selected_tickers is not None and self._fast_stream_enabled:
                return self._analysis_with_cache(ticker, force_refresh=True), had_cache
            return self._analysis_with_cache(ticker), had_cache

        # Keep preparation and model work overlapped. Kalshi's read governor
        # still serializes REST starts; Jev has its own bounded semaphore.
        # In fast modes compare results arriving within a short 150 ms window,
        # then submit the strongest fresh opportunity without waiting for every
        # slow market. Subsequent markets keep analyzing during submission.
        with ThreadPoolExecutor(max_workers=worker_count, thread_name_prefix="crypto-analysis") as pool:
            futures = {
                pool.submit(analyze_one, str(row["ticker"])): str(row["ticker"])
                for row in rows
            }
            pending = set(futures)
            ready: list[Candidate] = []
            dispatch_at: float | None = None
            while pending:
                timeout = max(0.0, dispatch_at - time.monotonic()) if dispatch_at is not None else None
                done, pending = wait(pending, timeout=timeout, return_when=FIRST_COMPLETED)
                for future in done:
                    ticker = futures[future]
                    try:
                        analysis, had_cache = future.result()
                        results[ticker] = (analysis, had_cache, None)
                        if analysis is None:
                            continue
                        candidate = self._candidate_from_analysis(analysis)
                        if candidate:
                            self._estimate_candidate_value(candidate, self._entry_budget())
                        self.latest_analyses = {**self.latest_analyses, ticker: analysis}
                        completed_candidates = [candidate] if candidate and candidate.expected_net_usd > 0 else []
                        self.latest_decisions = ([d for d in self.latest_decisions if d.get("ticker") != ticker]
                                                 + self._decision_rows({ticker: analysis}, completed_candidates))
                        self.pipeline_stats.update({
                            "completed": len(results), "total": len(rows),
                            "last_model_latency_seconds": (analysis.get("jev") or {}).get("_latency_seconds"),
                            "last_result_ts": now_ts(),
                        })
                        if (streaming_entries and allow_entries and self.entries_enabled and not self.is_killed
                                and candidate and candidate.expected_net_usd > 0):
                            ready.append(candidate)
                            if dispatch_at is None:
                                signal_ts = float((analysis.get("jev") or {}).get("_input_ts")
                                                  or analysis.get("created_ts") or now_ts())
                                remaining = max(0.0, 1.75 - (now_ts() - signal_ts))
                                dispatch_at = time.monotonic() + (0 if self.runtime()["profit_mode"] == "jev_direct" else min(0.15, remaining))
                    except Exception as exc:
                        results[ticker] = (None, False, exc)
                if ready and (not pending or (dispatch_at is not None and time.monotonic() >= dispatch_at)):
                    for candidate in sorted(ready, key=self._fast_rank_key, reverse=True):
                        if self.entries_enabled and not self.is_killed and self._risk_allows_entry(candidate):
                            if self._enter(candidate):
                                break
                    ready.clear()
                    dispatch_at = None

        # Reassemble in discovery order for stable dashboard output and tie breaks.
        self._paid_priority_ticker = None
        for row in rows:
            ticker = str(row["ticker"])
            analysis, had_cache, error = results.get(ticker, (None, False, None))
            if error is not None:
                self._log("analysis_error", f"{ticker}: {error}", level="warning")
                continue
            if analysis is None:
                continue
            analyses[ticker] = analysis
            if not had_cache:
                new_models += 1
            c = self._candidate_from_analysis(analysis)
            if c:
                all_candidates.append(c)
        if self.runtime()["profit_mode"] in {"max_net", "fast_swing", "adaptive", "jev_direct"}:
            budget = self._entry_budget()
            for c in all_candidates:
                self._estimate_candidate_value(c, budget)
            all_candidates = [c for c in all_candidates if c.expected_net_usd > 0]
            if self.runtime()["profit_mode"] in {"fast_swing", "adaptive", "jev_direct"}:
                all_candidates.sort(key=self._fast_rank_key, reverse=True)
            else:
                all_candidates.sort(key=lambda c: (c.expected_net_usd, c.robust_edge), reverse=True)
        else:
            all_candidates.sort(key=lambda c: (c.robust_edge, c.model_probability, c.visible_depth), reverse=True)
        self.latest_candidates = [asdict(c) for c in all_candidates]
        decisions = self._decision_rows(analyses, all_candidates)
        if selected_tickers is not None or self.runtime()["profit_mode"] == "jev_direct":
            self.latest_decisions = ([d for d in self.latest_decisions
                                      if d.get("ticker") not in analyses] + decisions)
            self.latest_analyses = {**self.latest_analyses, **analyses}
        else:
            self.latest_decisions = decisions
            self.latest_analyses = analyses
        self.last_candidate_ts = now_ts()
        local_count = sum(c.signal_source == "local_quant" for c in all_candidates)
        budget_exhausted = self._jev_budget()["budget_exhausted"]
        self.pipeline_stats.update({"phase": "local_only" if budget_exhausted else "idle",
                                    "cycle_seconds": time.perf_counter() - cycle_started,
                                    "local_candidates": local_count, "paid_candidates": len(all_candidates)-local_count})
        # Repeating the same no-op scan each second buries actionable messages.
        summary = (len(self.tracked_markets), len(all_candidates), local_count, budget_exhausted)
        if summary != getattr(self, "_scan_summary", None) or now_ts()-getattr(self, "_scan_log_ts", 0) >= 60:
            self._log("scan", f"Checked {len(self.tracked_markets)} markets; {local_count} local and {len(all_candidates)-local_count} Jev candidates", {"new_models": new_models})
            self._scan_summary, self._scan_log_ts = summary, now_ts()

        # Entries were considered as results arrived, under the execution lock.
        if not streaming_entries and allow_entries and self.entries_enabled and not self.is_killed:
            for candidate in all_candidates:
                if self._risk_allows_entry(candidate) and self._enter(candidate):
                    break

    def _estimate_candidate_value(self, c: Candidate, budget: float) -> None:
        if c.signal_source == "local_quant":
            # Batch fees were evaluated at this size by the local evaluator.
            # A changed budget must be re-evaluated, never extrapolated upward.
            if c.estimated_qty*c.ask + estimated_taker_fee(c.estimated_qty,c.ask,self.settings.kalshi_fee_coeff) > budget-.02:
                c.expected_net_usd = 0.0
            self._set_candidate_velocity(c)
            return
        cap = min(int(c.visible_depth), int(self.runtime()["max_contracts_per_order"]))
        c.estimated_qty = self._qty_affordable(c.ask, budget, cap)
        exit_reserve = (estimated_taker_fee(1, c.model_probability, self.settings.kalshi_fee_coeff)
                        if c.strategy == "settlement" else 0)
        c.expected_net_usd = c.estimated_qty * (c.robust_edge - exit_reserve)
        if c.strategy == "swing" and self.runtime()["profit_mode"] in {"fast_swing", "jev_direct"}:
            fill_probability, exit_slippage = self._execution_adjustments(c.asset, c.side)
            c.expected_fill_probability = fill_probability
            c.observed_exit_slippage = exit_slippage
            additional_slippage = max(0.0, exit_slippage-self.settings.swing_slippage_reserve)
            c.expected_net_usd = max(0.0, c.expected_net_usd-c.estimated_qty*additional_slippage) * fill_probability
        self._set_candidate_velocity(c)

    def _execution_adjustments(self, asset: str, side: str) -> tuple[float, float]:
        key = (asset, side)
        cached = self._execution_stats_cache.get(key)
        if cached and time.monotonic()-cached[0] < 5:
            return cached[1]
        with self._connect() as con:
            entries = con.execute("""SELECT requested_qty,filled_qty,estimated_fee,actual_fee
                FROM execution_samples
                WHERE asset=? AND side=? AND action='entry' ORDER BY id DESC LIMIT 100""",
                key).fetchall()
            exits = con.execute("""SELECT quoted_price,fill_price,estimated_fee,actual_fee,filled_qty
                FROM execution_samples
                WHERE asset=? AND side=? AND action='exit' AND filled_qty>0
                ORDER BY id DESC LIMIT 100""", key).fetchall()
        if len(entries) < 20:
            fill_probability = 1.0
        else:
            rate = sum(float(r["filled_qty"]) / max(1.0, float(r["requested_qty"])) for r in entries) / len(entries)
            fill_probability = max(.05, rate-1.28*math.sqrt(max(0.0, rate*(1-rate))/len(entries)))
        slippages = sorted(max(0.0, float(r["quoted_price"])-float(r["fill_price"]))
                           for r in exits if r["fill_price"] is not None)
        exit_slippage = slippages[int(.9*(len(slippages)-1))] if len(slippages) >= 20 else 0.0
        actual_fees = sorted(max(0.0, float(r["actual_fee"])-float(r["estimated_fee"]))
                             / max(1.0, float(r["filled_qty"]))
                             for r in list(entries)+list(exits)
                             if r["actual_fee"] is not None and float(r["filled_qty"]) > 0)
        if len(actual_fees) >= 20:
            exit_slippage += actual_fees[int(.9*(len(actual_fees)-1))]
        result = (fill_probability, exit_slippage)
        self._execution_stats_cache[key] = (time.monotonic(), result)
        return result

    def _record_execution_sample(self, *, asset: str, ticker: str, side: str,
                                 action: str, requested_qty: float, filled_qty: float,
                                 quoted_price: float, fill_price: float | None,
                                 latency_seconds: float, order_id: str | None = None) -> None:
        try:
            fee = (estimated_taker_fee(filled_qty, fill_price, self.settings.kalshi_fee_coeff)
                   if fill_price is not None and filled_qty > 0 else 0.0)
            with self._connect() as con:
                con.execute("""INSERT INTO execution_samples(ts,asset,ticker,side,action,
                    requested_qty,filled_qty,quoted_price,fill_price,estimated_fee,
                    latency_seconds,order_id)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (now_ts(), asset, ticker, side, action, requested_qty, filled_qty,
                     quoted_price, fill_price, fee, latency_seconds, order_id))
            self._execution_stats_cache.pop((asset, side), None)
            if order_id and filled_qty > 0 and hasattr(self.k, "get_fills"):
                self._ensure_fill_reconcile_thread()
        except Exception as exc:
            self._log("execution_sample_error", str(exc), level="warning")

    def _ensure_fill_reconcile_thread(self) -> None:
        if self._fill_reconcile_thread and self._fill_reconcile_thread.is_alive():
            return
        self._fill_reconcile_thread = threading.Thread(target=self._fill_reconcile_run,
                                                       daemon=True, name="kalshi-fill-reconcile")
        self._fill_reconcile_thread.start()

    def _fill_reconcile_run(self) -> None:
        # Exchange fee lookup is deliberately outside the order submission path.
        for attempt in range(4):
            if self.stop_event.wait(3 if attempt == 0 else 15):
                return
            try:
                if not self._reconcile_execution_fills():
                    return
            except Exception as exc:
                self._log("fill_reconcile_error", str(exc), level="warning")

    def _reconcile_execution_fills(self) -> int:
        with self._connect() as con:
            pending = [dict(r) for r in con.execute("""SELECT id,asset,side,order_id
                FROM execution_samples WHERE order_id IS NOT NULL AND actual_fee IS NULL
                AND filled_qty>0 ORDER BY id DESC LIMIT 200""")]
        if not pending:
            return 0
        fills = self.k.get_fills(limit=1000)
        by_order: dict[str, list[dict[str, Any]]] = {}
        for fill in fills:
            by_order.setdefault(str(fill.get("order_id") or ""), []).append(fill)
        updates = []
        for sample in pending:
            items = by_order.get(sample["order_id"]) or []
            if not items:
                continue
            try:
                qty = sum(float(f["count_fp"]) for f in items)
                if qty <= 0 or any(f.get("fee_cost") is None for f in items):
                    continue
                fee = sum(float(f["fee_cost"]) for f in items)
                price_key = "yes_price_dollars" if sample["side"] == "yes" else "no_price_dollars"
                price = sum(float(f["count_fp"])*float(f[price_key]) for f in items)/qty
                if not math.isfinite(fee) or not math.isfinite(price) or fee < 0:
                    continue
                updates.append((qty, price, fee, sample["id"]))
            except (KeyError, TypeError, ValueError, ZeroDivisionError):
                continue
        if updates:
            with self._connect() as con:
                con.executemany("""UPDATE execution_samples
                    SET filled_qty=?,fill_price=?,actual_fee=? WHERE id=?""", updates)
            self._execution_stats_cache.clear()
        return len(pending)-len(updates)

    @staticmethod
    def _set_candidate_velocity(c: Candidate) -> None:
        hold = (
            float(c.swing_hold_seconds or 0.0)
            if c.strategy == "swing"
            else float(c.seconds_to_close or 0.0)
        )
        c.expected_net_per_minute = c.expected_net_usd * 60.0 / max(1.0, hold)

    @staticmethod
    def _fast_rank_key(c: Candidate) -> tuple[float, float, float, float]:
        return c.expected_net_per_minute, c.expected_net_usd, c.robust_edge, -c.ask

    def _loss_cooldown_active(
        self,
        ticker: str,
        event_ticker: str | None = None,
        seconds: float = 1200.0,
    ) -> bool:
        """Wait after a loss for the same contract event, not just its strike."""
        event_ticker = str(event_ticker or "").strip()
        with self._connect() as con:
            if event_ticker:
                row = con.execute(
                    "SELECT exit_ts, realized_pnl FROM positions "
                    "WHERE status='closed' AND exit_ts IS NOT NULL AND (ticker=? OR event_ticker=?) "
                    "ORDER BY exit_ts DESC LIMIT 1",
                    (ticker, event_ticker),
                ).fetchone()
            else:
                row = con.execute(
                    "SELECT exit_ts, realized_pnl FROM positions WHERE ticker=? AND status='closed' AND exit_ts IS NOT NULL ORDER BY exit_ts DESC LIMIT 1",
                    (ticker,),
                ).fetchone()
        if not row:
            return False
        pnl = float(row["realized_pnl"] or 0.0)
        age = now_ts() - float(row["exit_ts"])
        if age >= (seconds if pnl < 0 else 10.0):
            return False
        scope = f"event {event_ticker}" if event_ticker else ticker
        last_log = self._cooldown_logged.get(scope, 0.0)
        if now_ts() - last_log > 60:
            self._cooldown_logged[scope] = now_ts()
            self._log(
                "cooldown",
                f"Skipping {scope}: last exit net ${pnl:+.2f} {age/60:.0f}m ago; re-entry cooldown",
            )
        return True

    def _has_open_ticker(self, ticker: str) -> bool:
        with self._connect() as con:
            row = con.execute("SELECT 1 FROM positions WHERE status='open' AND ticker=? LIMIT 1", (ticker,)).fetchone()
        return bool(row)

    def _risk_allows_entry(self, c: Candidate) -> bool:
        if self.is_killed:
            return False
        rt = self.runtime()
        pnl = self.pnl_summary()
        allocation = self.allocated_capital()
        if allocation <= 0:
            return False
        if pnl["open_positions"] >= rt["max_open_positions"]:
            return False
        if pnl["open_exposure"] >= allocation:
            return False
        if c.strategy == "settlement" and c.robust_edge < rt["min_robust_edge"]:
            return False
        if c.strategy == "swing" and c.robust_edge <= 0:
            return False
        if c.strategy == "price_only" and not 0.90 < c.ask < 1:
            return False
        return True

    def _position_size(self, c: Candidate, exchange_index: int) -> int:
        rt = self.runtime()
        budget = min(self._entry_budget(), self.shard_cash(exchange_index))
        if c.ask <= 0 or budget < c.ask:
            return 0
        depth_cap = max(1, int(math.floor(c.visible_depth)))
        order_cap = self._order_contract_cap() if c.strategy == "price_only" else int(rt["max_contracts_per_order"])
        cap = min(depth_cap, order_cap)
        return self._qty_affordable(c.ask, budget, cap)

    # ----------------------------- execution ---------------------------
    def _enter(self, c: Candidate) -> bool:
        with self.lock:
            mode = self.runtime()["profit_mode"]
            if c.strategy == "price_only":
                if mode != "price_only":
                    return False
                try:
                    return self._enter_price_only_locked(c)
                except Exception as exc:
                    self.entries_enabled = False
                    self.last_error = str(exc)
                    self._log("entry_error", f"Price Only paused: {c.ticker}: {exc}. Reconcile exchange orders before resuming.", level="error")
                    raise
            if mode == "price_only":
                return False
            if mode != "jev_direct":
                return self._enter_locked(c)
            try:
                entered = self._enter_locked(c)
            except Exception as exc:
                # An ambiguous exchange response must not trigger another buy.
                self.entries_enabled = False
                self.last_error = str(exc)
                self._log("entry_error", f"Jev Direct paused: {c.ticker}: {exc}. Reconcile exchange orders before resuming.", level="error")
                raise
            self._log("execution_result", f"Jev Direct {c.ticker}: " +
                      ("filled; managing exit" if entered else "not entered; quote, risk, or fill check failed"))
            return entered

    def _enter_price_only_batch(self, candidates: list[Candidate]) -> None:
        """Buy different markets together. Each order keeps its own journal line."""
        chosen: list[tuple[Candidate, float]] = []
        seen: set[str] = set()
        open_positions = self._open_positions()
        open_tickers = {p["ticker"] for p in open_positions}
        slots = self.runtime()["max_open_positions"] - len(open_positions)
        exposure = self.pnl_summary()["open_exposure"]
        allocation = self.allocated_capital()
        trade_budget = self._entry_budget()
        for candidate in candidates:
            if slots <= 0:
                break
            if candidate.ticker in seen or candidate.ticker in open_tickers:
                continue
            if not self._risk_allows_entry(candidate):
                continue
            cost = candidate.estimated_qty * candidate.ask + estimated_taker_fee(
                candidate.estimated_qty, candidate.ask, self.settings.kalshi_fee_coeff)
            if exposure + cost > allocation + 1e-9:
                continue
            exposure += cost
            slots -= 1
            seen.add(candidate.ticker)
            chosen.append((candidate, cost))
        if not chosen:
            return

        def run(item: tuple[Candidate, float]) -> None:
            candidate, _cost = item
            try:
                self._enter_price_only_locked(candidate, budget=trade_budget)
            except Exception as exc:
                self._log("entry_error", f"{candidate.ticker}: {exc}", level="error")

        with ThreadPoolExecutor(max_workers=min(8, len(chosen)), thread_name_prefix="price-entry") as pool:
            for future in as_completed([pool.submit(run, item) for item in chosen]):
                future.result()

    def _enter_price_only_locked(self, c: Candidate, budget: float | None = None) -> bool:
        if (not self.entries_enabled or self.is_killed or self._has_open_ticker(c.ticker)
                or self._loss_cooldown_active(c.ticker, c.event_ticker)):
            return False
        spend = self._entry_budget() if budget is None else budget
        row = next((r for r in self.tracked_markets if r.get("ticker") == c.ticker), None)
        if row is None:
            return False
        exchange_index = self.k.exchange_index_for_market(c.ticker)
        prebook = self.k.top_of_book(c.ticker)
        precheck, reason, _ = self._price_candidate(row, prebook, c.side, spend)
        if precheck is None:
            self._log("quote_recheck", f"Skipped {c.ticker}: {reason}")
            return False
        self._fund_shard_for_entry(exchange_index, spend)
        book = self.k.top_of_book(c.ticker)
        revised, reason, _ = self._price_candidate(row, book, c.side,
                                                    min(spend, self.shard_cash(exchange_index)))
        if revised is None or not self._risk_allows_entry(revised):
            self._log("quote_recheck", f"Skipped {c.ticker}: {reason}")
            return False
        qty = min(self._position_size(revised, exchange_index), revised.estimated_qty)
        if qty < 1:
            return False
        # Balance calls can take time. Refresh the executable quote immediately
        # before an IOC order. A later bid that nets a profit is the sell.
        final_book = self.k.top_of_book(c.ticker)
        final, reason, _ = self._price_candidate(row, final_book, c.side,
                                                  min(spend, self.shard_cash(exchange_index)))
        if (final is None or final.ask != revised.ask or final.bid != revised.bid
                or final.estimated_qty < qty or not self.entries_enabled or self.is_killed):
            self._log("quote_recheck", f"Skipped {c.ticker}: final live book changed or {reason}")
            return False
        self._log("order_attempt", f"Submitting {c.ticker} {c.side.upper()} x{qty} @ {final.ask:.3f} on exchange_index={exchange_index}",
                  {"ticker": c.ticker, "side": c.side, "qty": qty, "ask": final.ask, "exchange_index": exchange_index})
        order_started = time.perf_counter()
        response = self.k.buy_outcome(c.ticker, c.side, qty, final.ask)
        latency = time.perf_counter() - order_started
        fill_qty = float(response.get("fill_count") or response.get("fill_count_fp") or 0)
        if fill_qty <= 0:
            self._record_execution_sample(asset=c.asset, ticker=c.ticker, side=c.side,
                                          action="entry", requested_qty=qty, filled_qty=0,
                                          quoted_price=final.ask, fill_price=None,
                                          latency_seconds=latency)
            self._log("entry", f"IOC did not fill {c.ticker} {c.side.upper()} @ {final.ask:.3f}")
            return False
        fill_price = final.ask
        if response.get("average_fill_price") not in (None, ""):
            yes_fill = float(response["average_fill_price"])
            fill_price = yes_fill if c.side == "yes" else 1.0 - yes_fill
        self._record_execution_sample(asset=c.asset, ticker=c.ticker, side=c.side,
                                      action="entry", requested_qty=qty, filled_qty=fill_qty,
                                      quoted_price=final.ask, fill_price=fill_price,
                                      latency_seconds=latency, order_id=response.get("order_id"))
        fee = estimated_taker_fee(fill_qty, fill_price, self.settings.kalshi_fee_coeff)
        total = fill_qty * fill_price + fee
        entry_analysis = {**row, "execution_mode": "price_only", "signal_source": "price_only",
                          "market": final_book, "price_target": final.price_target,
                          "created_ts": now_ts()}
        with self._connect() as con:
            con.execute("""INSERT INTO positions(
                ticker,event_ticker,asset,side,strategy,qty,entry_price,entry_fee,entry_total,entry_ts,
                model_probability,quant_probability,jev_probability,robust_edge,snapshot_id,order_id,
                status,last_bid,last_mark_pnl,peak_mark_pnl,last_mark_ts,price_target,entry_analysis
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?, 'open',?,?,?,?,?,?)""",
                (c.ticker,c.event_ticker,c.asset,c.side,"price_only",fill_qty,fill_price,fee,total,now_ts(),
                 0,0,0,final.robust_edge,final.snapshot_id,response.get("order_id"),
                 final.bid,0.0,0.0,now_ts(),final.price_target,json.dumps(entry_analysis, default=str)))
        self._balance_cache_ts = 0.0
        self._log("entry", f"OPEN {c.asset} {c.ticker} {c.side.upper()} x{fill_qty:g} @ {fill_price:.3f} [PRICE ONLY]",
                  {"strategy": "price_only", "price_target": final.price_target, "entry_total": total})
        return True

    def _enter_locked(self, c: Candidate) -> bool:
        if (
            not self.entries_enabled
            or self.is_killed
            or self._has_open_ticker(c.ticker)
            or self._loss_cooldown_active(c.ticker, c.event_ticker)
        ):
            return False
        # Execution may refresh prices but never wait on a remote model. An old
        # signal fails the same candidate and final-book gates used by scans.
        if c.signal_source == "local_quant":
            payload = None
        else:
            cache = self._cache_get(c.ticker)
            if not cache:
                return False
            payload = dict(cache["jev"])
            payload["_age_seconds"] = now_ts() - cache["created_ts"]
        fresh = self.engine.analyze(c.ticker, jev_override=payload, allow_jev=False,
                                    min_edge=self.runtime()["min_robust_edge"])
        fresh["signal_source"] = c.signal_source
        fresh["execution_mode"] = self.runtime()["profit_mode"]
        revised = self._candidate_from_analysis(fresh) if fresh else None
        if revised is None or revised.side != c.side or revised.strategy != c.strategy or not self._risk_allows_entry(revised):
            return False
        c = revised
        if self.runtime()["profit_mode"] in {"max_net", "fast_swing", "adaptive", "jev_direct"}:
            self._estimate_candidate_value(c, self._entry_budget())
            if c.expected_net_usd <= 0:
                return False
        final_bid_depth: int | None = None
        if c.strategy == "swing" and self.runtime()["profit_mode"] in {"fast_swing", "adaptive", "jev_direct"}:
            book = self.k.top_of_book(c.ticker)
            quote = book.get(f"{c.side}_ask")
            bid = book.get(f"{c.side}_bid")
            input_book = (payload or {}).get("_quotes") or {}
            age = now_ts() - float((fresh.get("jev") or {}).get("_input_ts") or 0)
            price = fresh.get("price") or {}
            cf_age = price.get("cf_stream_age_seconds")
            cf_source_age = price.get("cf_source_age_seconds")
            cf_connected = bool(price.get("cf_stream_connected"))
            stream = getattr(self.engine, "cf_stream", None)
            if stream is not None and hasattr(stream, "meta"):
                try:
                    cf_meta = stream.meta(c.asset)
                    cf_age = cf_meta.get("cf_stream_age_seconds")
                    cf_source_age = cf_meta.get("cf_source_age_seconds")
                    cf_connected = bool(cf_meta.get("cf_stream_connected"))
                except Exception:
                    cf_age = None
                    cf_source_age = None
                    cf_connected = False
            try:
                cf_age = float(cf_age)
            except (TypeError, ValueError):
                cf_age = float("inf")
            try:
                cf_source_age = float(cf_source_age)
            except (TypeError, ValueError):
                cf_source_age = float("inf")
            quote_age = book.get("quote_event_age_ms")
            try:
                quote_age = float(quote_age)
            except (TypeError, ValueError):
                quote_age = float("inf")
            if (
                quote is None
                or bid is None
                or abs(float(quote) - c.ask) > 1e-9
                or (self.runtime()["profit_mode"] in {"fast_swing", "jev_direct"}
                    and input_book.get(f"{c.side}_bid") is not None
                    and abs(float(bid)-float(input_book[f"{c.side}_bid"])) > 1e-9)
                or (self.runtime()["profit_mode"] in {"fast_swing", "jev_direct"}
                    and input_book.get("book_generation") is not None
                    and book.get("book_generation") != input_book["book_generation"])
                or not 0 <= age <= 2
                or not bool(price.get("exact_cf_live"))
                or not cf_connected
                or cf_age > 2.0
                or not -1.0 <= cf_source_age <= 2.0
                or quote_age > 1000.0
                or book.get("quote_source") != "kalshi_ws_orderbook"
                or not book.get("book_consistent")
            ):
                self._log("quote_recheck", f"Skipped {c.ticker}: fast signal, exact feed, or live quote was stale")
                return False
            # Re-score the same Jev path at the final executable book.  This
            # catches a bid deterioration that would erase the modeled path EV.
            final_analysis = dict(fresh)
            final_analysis["market"] = {**(fresh.get("market") or {}), **book}
            final = self._candidate_from_analysis(final_analysis)
            if final is None or final.side != c.side or final.strategy != c.strategy:
                self._log("quote_recheck", f"Skipped {c.ticker}: final book no longer supports the swing path")
                return False
            c = final
            if (float(quote) - float(bid) > .02 + 1e-9
                    or float(bid) <= c.ask - float(c.swing_stop_move or self.runtime()["swing_stop_move"])):
                return False
            final_bid_depth = int(float(book.get(f"{c.side}_bid_size") or 0))
            c.bid = float(bid)
        exchange_index = self.k.exchange_index_for_market(c.ticker)
        if self.runtime()["profit_mode"] not in {"fast_swing", "jev_direct"}:
            self._fund_shard_for_entry(exchange_index, self._entry_budget())
        qty = self._position_size(c, exchange_index)
        if c.signal_source == "local_quant":
            qty = min(qty, c.estimated_qty)
        if final_bid_depth is not None:
            qty = min(qty, final_bid_depth)
        if qty < 1:
            self._log(
                "size",
                f"Skipped {c.ticker}: shard {exchange_index} cannot pay one contract at {c.ask:.3f}",
            )
            return False
        entry_cost = qty * c.ask + estimated_taker_fee(qty, c.ask, self.settings.kalshi_fee_coeff)
        exit_value = qty * (c.bid or 0) - estimated_taker_fee(qty, c.bid or 0, self.settings.kalshi_fee_coeff)
        if entry_cost - exit_value >= entry_cost * self.runtime()["stop_loss_pct"] * .75:
            self._log("size", f"Skipped {c.ticker}: spread plus fees consumes the stop budget")
            return False
        if not self.entries_enabled or self.is_killed:
            return False
        if c.signal_source == "local_quant":
            final_analysis = dict(fresh)
            final_analysis["market"] = self.k.top_of_book(c.ticker)
            final_analysis["price"] = dict(fresh["price"])
            if hasattr(self.engine, "cf_stream"):
                final_analysis["price"].update(self.engine.cf_stream.meta(c.asset))
            final = self._local_candidate(final_analysis, qty_cap=qty)
            if final is None or final.side != c.side or final.ask != c.ask or final.estimated_qty < qty:
                self._log("quote_recheck", f"Skipped {c.ticker}: local net value, depth or freshness changed during sizing")
                return False
            c = final
            fresh = final_analysis
        if c.strategy == "swing" and self.runtime()["profit_mode"] in {"fast_swing", "adaptive", "jev_direct"}:
            # Funding/balance calls can consume the entire signal lifetime.
            # Recheck after them, immediately before the order is submitted.
            book = self.k.top_of_book(c.ticker)
            age = now_ts() - float(payload.get("_input_ts") or 0)
            if (not 0 <= age <= 2 or not book.get("market_stream_connected")
                    or not book.get("book_consistent")
                    or float(book.get("quote_event_age_ms") if book.get("quote_event_age_ms") is not None else float("inf")) > 1000
                    or book.get(f"{c.side}_ask") != c.ask
                    or (self.runtime()["profit_mode"] in {"fast_swing", "jev_direct"}
                        and input_book.get(f"{c.side}_bid") is not None
                        and book.get(f"{c.side}_bid") != input_book[f"{c.side}_bid"])
                    or float(book.get(f"{c.side}_bid") or 0) < float(c.bid or 0)
                    or float(book.get(f"{c.side}_ask_size") or 0) < qty
                    or float(book.get(f"{c.side}_bid_size") or 0) < qty):
                self._log("quote_recheck", f"Skipped {c.ticker}: signal or depth changed during sizing")
                return False
        self._log(
            "order_attempt",
            f"Submitting {c.ticker} {c.side.upper()} x{qty} @ {c.ask:.3f} on exchange_index={exchange_index}",
            {"ticker": c.ticker, "side": c.side, "qty": qty, "ask": c.ask, "exchange_index": exchange_index},
        )
        order_started = time.perf_counter()
        response = self.k.buy_outcome(c.ticker, c.side, qty, c.ask)
        order_latency = time.perf_counter() - order_started
        fill_qty = float(response.get("fill_count") or response.get("fill_count_fp") or 0.0)
        if fill_qty <= 0:
            self._record_execution_sample(asset=c.asset, ticker=c.ticker, side=c.side,
                                          action="entry", requested_qty=qty, filled_qty=0,
                                          quoted_price=c.ask, fill_price=None,
                                          latency_seconds=order_latency)
            self._log(
                "entry",
                f"IOC did not fill {c.ticker} {c.side.upper()} @ {c.ask:.3f} (exchange_index={exchange_index})"
            )
            return False
        fill_price = c.ask
        yes_fill = response.get("average_fill_price")
        if yes_fill not in (None, ""):
            yes_fill = float(yes_fill)
            fill_price = yes_fill if c.side == "yes" else 1.0 - yes_fill
        self._record_execution_sample(asset=c.asset, ticker=c.ticker, side=c.side,
                                      action="entry", requested_qty=qty, filled_qty=fill_qty,
                                      quoted_price=c.ask, fill_price=fill_price,
                                      latency_seconds=order_latency,
                                      order_id=response.get("order_id"))
        fee = estimated_taker_fee(fill_qty, fill_price, self.settings.kalshi_fee_coeff)
        total = fill_qty * fill_price + fee
        order_id = response.get("order_id")
        with self._connect() as con:
            con.execute(
                """INSERT INTO positions(
                    ticker,event_ticker,asset,side,strategy,max_hold_seconds,qty,entry_price,entry_fee,entry_total,entry_ts,
                    model_probability,quant_probability,jev_probability,robust_edge,snapshot_id,order_id,
                    status,last_bid,last_mark_pnl,peak_mark_pnl,last_mark_ts
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?, 'open',?,?,?,?)""",
                (c.ticker,c.event_ticker,c.asset,c.side,c.strategy,
                 float(c.swing_hold_seconds or self.runtime()["swing_max_hold_seconds"]) if c.strategy == "swing" else None,
                 fill_qty,fill_price,fee,total,now_ts(),
                 c.model_probability,c.quant_probability,c.jev_probability,c.robust_edge,c.snapshot_id,order_id,
                 c.bid,0.0,0.0,now_ts()),
            )
        with self._connect() as con:
            con.execute("UPDATE positions SET entry_analysis=? WHERE status='open' AND ticker=?",
                        (json.dumps(fresh, default=str), c.ticker))
        if c.strategy == "swing":
            with self._connect() as con:
                con.execute("UPDATE positions SET swing_target_price=?,swing_stop_price=? WHERE status='open' AND ticker=?",
                            (min(.99, c.ask + float(c.swing_target_move or self.runtime()["swing_target_move"])),
                             max(.01, c.ask - float(c.swing_stop_move or self.runtime()["swing_stop_move"])), c.ticker))
        self._balance_cache_ts = 0.0
        self._log("entry", f"OPEN {c.asset} {c.ticker} {c.side.upper()} x{fill_qty:g} @ {fill_price:.3f} [{c.strategy.upper()}]", {
            "strategy": c.strategy, "entry_reason": c.entry_reason,
            "swing_probability": c.swing_probability,
            "swing_policy": c.swing_policy_id,
            "swing_target_move": c.swing_target_move,
            "swing_stop_move": c.swing_stop_move,
            "swing_hold_seconds": c.swing_hold_seconds,
            "entry_total": total, "model_probability": c.model_probability,
            "quant_probability": c.quant_probability, "jev_probability": c.jev_probability,
            "robust_edge": c.robust_edge,
        })
        return True

    @staticmethod
    def _fast_exit_reason(
        *, bid, target, stop, net, age, max_hold, seconds_left, close_buffer,
        trailing_active=False, trailing_floor=0.0,
    ):
        if bid <= stop:
            return "swing_stop"
        if bid >= target and net > 0:
            return "swing_target"
        if trailing_active and net > 0 and net <= trailing_floor:
            return "trailing_profit_lock"
        if seconds_left <= close_buffer:
            return "pre_expiry_exit"
        if age >= max_hold:
            return "swing_timeout"
        return None

    def _monitor_positions(self):
        positions = self._open_positions()
        self._exchange_rows = None
        if positions:
            try:
                rows = self.k.get_positions()
                self._exchange_rows = rows if isinstance(rows, list) else None
            except Exception as exc:
                self._log("position_reconcile", f"Exchange position read failed: {exc}", level="warning")
        # Quote checks run concurrently. Per-position locks and a fresh ledger
        # read prevent duplicate exits without serializing unrelated positions.
        if positions:
            with ThreadPoolExecutor(max_workers=min(8, len(positions)), thread_name_prefix="position-check") as pool:
                for result in as_completed([pool.submit(self._monitor_position, p) for p in positions]):
                    result.result()
        self._update_high_water()

    def _held_contracts(self, rows: list[dict[str, Any]], ticker: str, side: str) -> float:
        total = 0.0
        for row in rows:
            if str(row.get("ticker") or "").upper() != str(ticker).upper():
                continue
            raw = row.get("position_fp", row.get("position"))
            try:
                signed = float(raw or 0.0)
            except (TypeError, ValueError):
                continue
            total += signed if str(side).lower() == "yes" else -signed
        return max(0.0, total)

    def _close_ledger_position(self, p, *, exit_price: float, realized: float, reason: str) -> bool:
        with self._connect() as con:
            updated = con.execute(
                """UPDATE positions SET status='closed', exit_price=?, exit_fee=0, exit_ts=?,
                   realized_pnl=?, exit_reason=?, last_mark_pnl=? WHERE id=? AND status='open'""",
                (exit_price, now_ts(), realized, reason, realized, int(p["id"])),
            ).rowcount
        if not updated:
            return False
        self._balance_cache_ts = 0.0
        self._record_loss_streak(realized)
        self._log("exit", f"CLOSE {p['asset']} {p['ticker']} {str(p['side']).upper()} x{float(p['qty']):g} @ {exit_price:.3f} | net {realized:+.2f} | {reason}", {"realized_pnl": realized})
        return True

    def _monitor_position(self, p):
        try:
            market = (self.engine._market_for_analysis(p["ticker"])
                      if hasattr(self.engine, "_market_for_analysis") else self.k.get_market(p["ticker"]))
            status = str((market or {}).get("status") or "").lower()
            result = str((market or {}).get("result") or "").lower()
            if status in {"finalized", "settled", "determined"} and result in {"yes", "no"}:
                won = str(p["side"]).lower() == result
                payout = float(p["qty"]) if won else 0.0
                self._close_ledger_position(
                    p, exit_price=1.0 if won else 0.0,
                    realized=payout - float(p["entry_total"]), reason="settlement")
                return
            rows = getattr(self, "_exchange_rows", None)
            if (isinstance(rows, list) and now_ts() - float(p["entry_ts"]) > 30
                    and self._held_contracts(rows, p["ticker"], p["side"]) < 0.01):
                bid = float(p.get("last_bid") or 0.0)
                proceeds = float(p["qty"]) * bid
                self._close_ledger_position(
                    p, exit_price=bid, realized=proceeds - float(p["entry_total"]),
                    reason="exchange_flat")
                return
            # Market summaries can contain an old bid if the book read fails.
            # A reduce-only IOC exit must use an executable book quote.
            snap = self.k.top_of_book(p["ticker"])
            bid = snap.get("yes_bid") if p["side"] == "yes" else snap.get("no_bid")
            if bid is None:
                return
            bid = float(bid)
            qty = float(p["qty"])
            exit_fee = estimated_taker_fee(qty, bid, self.settings.kalshi_fee_coeff)
            proceeds = qty * bid - exit_fee
            net = proceeds - float(p["entry_total"])
            peak = max(float(p.get("peak_mark_pnl") or 0.0), net)
            with self._connect() as con:
                con.execute("UPDATE positions SET last_bid=?,last_mark_pnl=?,peak_mark_pnl=?,last_mark_ts=? WHERE id=?", (bid,net,peak,now_ts(),p["id"]))

            rt = self.runtime()
            target = max(rt["min_take_profit_usd"], float(p["entry_total"]) * rt["take_profit_pct"])
            stop = float(p["entry_total"]) * rt["stop_loss_pct"]
            trailing_active = peak >= float(p["entry_total"]) * rt["trailing_activation_pct"]
            trailing_floor = peak - float(p["entry_total"]) * rt["trailing_giveback_pct"]
            current = self.latest_analyses.get(p["ticker"]) or {}
            fresh_model = now_ts() - float(current.get("created_ts") or 0) < 60 and (current.get("jev") or {}).get("_contract_version") == 6
            fair = float(current["model_p_above"]) if fresh_model else None
            if fair is not None and p["side"] == "no":
                fair = 1.0 - fair
            fair_exit = fair - .012 if fair is not None else float("inf")
            close_ts = parse_time(self.k.close_time(market))
            seconds_left = (close_ts - now_ts()) if close_ts else 9999
            age_seconds = max(0.0, now_ts() - float(p["entry_ts"]))
            strategy = str(p.get("strategy") or "settlement")
            if strategy == "price_only":
                reason = self._price_only_exit_reason(
                    p, bid=bid, net=net, peak=peak, seconds_left=seconds_left, rt=rt)
                if reason:
                    self._exit_position(int(p["id"]), bid, reason)
                    return
                if bid + 1e-9 < float(p["entry_price"]):
                    self._hold_rather_than_sell_below_entry(
                        p, bid, net, stop, age_seconds, seconds_left, rt)
                return
            max_hold = float(p.get("max_hold_seconds") or rt.get("swing_max_hold_seconds", self.settings.swing_max_hold_seconds))
            current_candidate = next((c for c in self.latest_candidates if c.get("ticker") == p["ticker"] and c.get("side") == p["side"]), None)
            reason = None
            swing_target = float(p.get("swing_target_price") or min(.99, float(p["entry_price"]) + rt["swing_target_move"]))
            swing_stop = float(p.get("swing_stop_price") or max(.01, float(p["entry_price"]) - rt["swing_stop_move"]))
            if strategy == "swing" and bid >= swing_target and net > 0:
                reason = "swing_target"
            elif strategy == "swing" and bid <= swing_stop:
                reason = "swing_stop"
            elif strategy != "swing" and net >= target:
                reason = "take_profit"
            elif trailing_active and net > 0 and net <= trailing_floor:
                reason = "trailing_profit_lock"
            elif net <= -stop and (age_seconds >= 20 or net <= -2.0 * stop):
                reason = "position_stop"
            elif strategy == "swing" and age_seconds >= max_hold:
                reason = "swing_timeout"
            elif strategy == "swing" and age_seconds >= 30 and current_candidate is None and net > 0:
                reason = "swing_signal_faded"
            elif bid >= fair_exit and net > 0:
                reason = "fair_value_reached"
            elif seconds_left <= rt["exit_before_close_seconds"]:
                reason = "pre_expiry_exit"
            try:
                fast_entry = (
                    strategy == "swing"
                    and json.loads(p.get("entry_analysis") or "{}").get("execution_mode") in {"fast_swing", "adaptive", "jev_direct"}
                )
            except (ValueError, TypeError):
                fast_entry = False
            if fast_entry:
                # Evaluate the same target/stop/horizon Jev was asked about;
                # do not substitute an unrelated settlement fair-value exit.
                reason = self._fast_exit_reason(
                    bid=bid, target=swing_target, stop=swing_stop, net=net,
                    age=age_seconds, max_hold=max_hold, seconds_left=seconds_left,
                    close_buffer=rt["exit_before_close_seconds"],
                    trailing_active=trailing_active, trailing_floor=trailing_floor)
            if reason:
                self._exit_position(int(p["id"]), bid, reason)
        except Exception as exc:
            self._log("position_error", f"{p['ticker']}: {exc}", level="warning")

    def _price_only_exit_reason(self, p, *, bid: float, net: float, peak: float,
                                 seconds_left: float, rt: dict) -> str | None:
        """Sell when the bid reaches 98¢. Also cash out a stake that is half gone or under 5¢."""
        entry_total = float(p["entry_total"])
        if bid + 1e-9 < 0.05:
            return "failed_below_5c"
        if entry_total > 0 and net <= -0.50 * entry_total + 1e-9:
            return "lost_most_of_bet"
        if bid + 1e-9 >= 0.98:
            return "reached_98c"
        return None

    def _price_only_lost_most(self, p, bid: float) -> bool:
        entry_total = float(p["entry_total"])
        if entry_total <= 0:
            return False
        qty = max(0.0, float(p["qty"]))
        exit_fee = estimated_taker_fee(qty, float(bid), self.settings.kalshi_fee_coeff)
        stake_left = qty * float(bid) - exit_fee
        return stake_left <= entry_total * 0.50 + 1e-9

    def _hold_rather_than_sell_below_entry(self, p, bid, net, stop, age_seconds, seconds_left, rt):
        would_stop = net <= -stop and (age_seconds >= 20 or net <= -2.0 * stop)
        would_expiry = seconds_left <= rt["exit_before_close_seconds"]
        if not (would_stop or would_expiry):
            return
        scope = f"below-entry:{p['id']}"
        last_log = self._cooldown_logged.get(scope, 0.0)
        if now_ts() - last_log <= 60:
            return
        self._cooldown_logged[scope] = now_ts()
        self._log(
            "exit",
            f"Holding {p['ticker']} {str(p['side']).upper()}: bid {float(bid):.3f} is below entry {float(p['entry_price']):.3f}; not selling lower",
            level="warning",
        )

    def _exit_position(self, position_id: int, bid: float, reason: str) -> bool:
        # Serialize duplicate attempts for one position, while allowing unrelated
        # positions to submit reduce-only IOC exits concurrently.
        with self._exit_locks_guard:
            position_lock = self._exit_locks.setdefault(int(position_id), threading.Lock())
        with position_lock:
            return self._exit_position_locked(position_id, bid, reason)

    def _exit_position_locked(self, position_id: int, bid: float, reason: str) -> bool:
        with self._connect() as con:
            row = con.execute("SELECT * FROM positions WHERE id=? AND status='open'", (position_id,)).fetchone()
        if not row:
            return False
        p = dict(row)
        failed_contract = reason == "failed_below_5c" and float(bid) + 1e-9 < 0.05
        lost_most = reason == "lost_most_of_bet" and self._price_only_lost_most(p, float(bid))
        if (str(p.get("strategy") or "") == "price_only" and reason != "manual_exit"
                and not failed_contract and not lost_most):
            entry_price = float(p["entry_price"])
            if float(bid) + 1e-9 < entry_price:
                self._log(
                    "exit",
                    f"Refused sell below entry {p['ticker']} {str(p['side']).upper()} @ {float(bid):.3f} < {entry_price:.3f}",
                    level="warning",
                )
                return False
        qty = float(p["qty"])
        self._log(
            "order_attempt",
            f"Cashing out {p['ticker']} {str(p['side']).upper()} x{qty:g} @ {float(bid):.3f}",
            {"ticker": p["ticker"], "side": p["side"], "qty": qty, "bid": float(bid), "reason": reason},
        )
        order_started = time.perf_counter()
        response = self.k.sell_outcome(p["ticker"], p["side"], qty, float(bid))
        order_latency = time.perf_counter() - order_started
        fill_qty = float(response.get("fill_count") or response.get("fill_count_fp") or 0.0)
        if fill_qty <= 0:
            self._record_execution_sample(asset=p["asset"], ticker=p["ticker"], side=p["side"],
                                          action="exit", requested_qty=qty, filled_qty=0,
                                          quoted_price=float(bid), fill_price=None,
                                          latency_seconds=order_latency)
            self._log("exit", f"Exit IOC did not fill {p['ticker']} {p['side'].upper()} @ {bid:.3f}", level="warning")
            return False
        exit_price = float(bid)
        yes_fill = response.get("average_fill_price")
        if yes_fill not in (None, ""):
            yes_fill = float(yes_fill)
            exit_price = yes_fill if p["side"] == "yes" else 1.0 - yes_fill
        self._record_execution_sample(asset=p["asset"], ticker=p["ticker"], side=p["side"],
                                      action="exit", requested_qty=qty, filled_qty=fill_qty,
                                      quoted_price=float(bid), fill_price=exit_price,
                                      latency_seconds=order_latency,
                                      order_id=response.get("order_id"))
        exit_fee = estimated_taker_fee(fill_qty, exit_price, self.settings.kalshi_fee_coeff)
        allocated_entry = float(p["entry_total"]) * (fill_qty / qty)
        realized = fill_qty * exit_price - exit_fee - allocated_entry
        remaining = max(0.0, qty - fill_qty)
        order_id = response.get("order_id")
        with self._connect() as con:
            if remaining > 0.009:
                fraction = remaining / qty
                con.execute(
                    "UPDATE positions SET qty=?,entry_fee=?,entry_total=?,last_mark_pnl=0,peak_mark_pnl=0,last_mark_ts=? WHERE id=?",
                    (remaining,float(p["entry_fee"])*fraction,float(p["entry_total"])*fraction,now_ts(),position_id),
                )
                con.execute(
                    """INSERT INTO positions(ticker,event_ticker,asset,side,strategy,max_hold_seconds,qty,entry_price,entry_fee,entry_total,entry_ts,model_probability,quant_probability,jev_probability,robust_edge,snapshot_id,order_id,status,exit_price,exit_fee,exit_ts,exit_order_id,realized_pnl,exit_reason,price_target)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?, 'closed',?,?,?,?,?,?,?)""",
                    (p["ticker"],p["event_ticker"],p["asset"],p["side"],p.get("strategy") or "settlement",p.get("max_hold_seconds"),fill_qty,p["entry_price"],float(p["entry_fee"])*(fill_qty/qty),allocated_entry,p["entry_ts"],p["model_probability"],p["quant_probability"],p["jev_probability"],p["robust_edge"],p["snapshot_id"],p["order_id"],exit_price,exit_fee,now_ts(),order_id,realized,reason,p.get("price_target")),
                )
            else:
                con.execute(
                    "UPDATE positions SET status='closed',exit_price=?,exit_fee=?,exit_ts=?,exit_order_id=?,realized_pnl=?,exit_reason=?,last_mark_pnl=? WHERE id=?",
                    (exit_price,exit_fee,now_ts(),order_id,realized,reason,realized,position_id),
                )
        self._balance_cache_ts = 0.0
        self._record_loss_streak(realized)
        self._log("exit", f"CLOSE {p['asset']} {p['ticker']} {p['side'].upper()} x{fill_qty:g} @ {exit_price:.3f} | net {realized:+.2f} | {reason}", {"realized_pnl": realized})
        return True

    def close_position(self, position_id: int, confirmation: str = "") -> dict[str, Any]:
        if confirmation.strip() != "CLOSE LIVE CRYPTO":
            raise RuntimeError('Type exactly "CLOSE LIVE CRYPTO" to manually close a real-money crypto position.')
        with self._connect() as con:
            row = con.execute("SELECT * FROM positions WHERE id=? AND status='open'", (int(position_id),)).fetchone()
        if not row:
            raise RuntimeError("Open bot-managed position not found")
        p = dict(row)
        market = self.k.get_market(p["ticker"])
        snap = self.k.market_snapshot(market, include_book=True)
        bid = snap.get("yes_bid") if p["side"] == "yes" else snap.get("no_bid")
        if bid is None:
            raise RuntimeError("No executable bid available")
        if not self._exit_position(int(position_id), float(bid), "manual_exit"):
            raise RuntimeError("Exit order did not fill")
        return self.status()

    def _liquidate_all(self, reason: str):
        for p in self._open_positions():
            try:
                market = self.k.get_market(p["ticker"])
                snap = self.k.market_snapshot(market, include_book=True)
                bid = snap.get("yes_bid") if p["side"] == "yes" else snap.get("no_bid")
                if bid is not None:
                    self._exit_position(int(p["id"]), float(bid), reason)
            except Exception as exc:
                self._log("exit_error", f"{p['ticker']}: {exc}", level="error")

    def _record_loss_streak(self, realized: float):
        streak = int(self._state_get("consecutive_losses", "0") or 0)
        if realized < -1e-9:
            streak += 1
        elif realized > 1e-9:
            streak = 0
        self._state_set("consecutive_losses", streak)

    # ------------------------- survival / kill -------------------------
    def _bot_equity(self) -> float:
        baseline = float(self._state_get("session_baseline_allocation", "0") or 0)
        if baseline <= 0:
            baseline = max(1.0, self.allocated_capital())
            self._state_set("session_baseline_allocation", baseline)
        return baseline + self.pnl_summary()["session_pnl"]

    def _update_high_water(self):
        equity = self._bot_equity()
        high = float(self._state_get("high_water_equity", str(equity)) or equity)
        if equity > high:
            self._state_set("high_water_equity", equity)

    def _session_net_since_reset(self) -> float:
        offset = float(self._state_get("session_pnl_offset", "0") or 0)
        return self.pnl_summary()["session_pnl"] - offset

    def _check_kill_conditions(self):
        if self.is_killed:
            return
        allocation = self.allocated_capital()
        if allocation <= 0:
            return
        net = self._session_net_since_reset()
        rt = self.runtime()
        # Session loss, drawdown, loss streak, and the survival window do not kill.
        # Standard mode stops only after losing 90% of allotted capital.
        # Price Only and Jev Direct stop after the saved pot-kill percent.
        if rt["profit_mode"] in {"jev_direct", "price_only"}:
            loss_limit = float(rt.get("pot_kill_pct") or 0.10)
        else:
            loss_limit = .90
        if net <= -loss_limit * allocation:
            self.kill(
                f"session net {net:+.2f} lost {abs(net)/allocation:.0%} of allotted {allocation:.2f}"
            )

    # ------------------------------- API -------------------------------
    def scan_now(self) -> dict[str, Any]:
        with self.lock:
            if self.scan_thread and self.scan_thread.is_alive():
                return self.status()
            self.scan_thread = threading.Thread(target=self._preview_scan, daemon=True, name="jev-preview")
            self.scan_thread.start()
        return self.status()

    def _preview_scan(self):
        try:
            self.engine.start_live_feeds()
            self._discover_markets()
            self._refresh_candidates_and_maybe_enter(allow_entries=False)
            self._log("preview", "Read-only scan completed; no entry orders submitted")
        except Exception as exc:
            self._log("analysis_error", f"Preview: {exc}", level="warning")

    def journal(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._connect() as con:
            rows = con.execute("SELECT * FROM journal ORDER BY id DESC LIMIT ?", (max(1,min(500,int(limit))),)).fetchall()
        out = []
        for row in rows:
            d = dict(row)
            try:
                d["data"] = json.loads(d["data"]) if d.get("data") else None
            except Exception:
                pass
            d["time"] = iso(float(d["ts"]))
            out.append(d)
        return out

    def positions(self) -> list[dict[str, Any]]:
        with self._connect() as con:
            rows = con.execute("SELECT * FROM positions ORDER BY id DESC LIMIT 200").fetchall()
        result = []
        for row in rows:
            position = {k: row[k] for k in row.keys() if k != "entry_analysis"}
            try:
                analysis = json.loads(row["entry_analysis"] or "{}")
            except (ValueError, TypeError):
                analysis = {}
            if not isinstance(analysis, dict):
                analysis = {}
            for key in ("title", "subtitle", "market_type", "contract_terms", "threshold", "close_time"):
                position[key] = analysis.get(key)
            result.append(position)
        return result

    def status(self) -> dict[str, Any]:
        pnl = self.pnl_summary()
        equity = self._bot_equity()
        high = float(self._state_get("high_water_equity", str(equity)) or equity)
        return {
            "server_ts": now_ts(),
            "running": self.running,
            "entries_enabled": self.entries_enabled,
            "killed": self.is_killed,
            "kill_reason": self.kill_reason,
            "mode": "live",
            "environment": "prod",
            "real_money_armed": self.settings.live_fully_armed,
            "credentials_ready": bool(self.settings.kalshi_api_key_id and self.settings.kalshi_private_key_path),
            "jev_ready": bool(self.settings.openrouter_api_key),
            "session_started": iso(self.session_started_ts) if self.session_started_ts else None,
            "last_discovery": iso(self.last_discovery_ts) if self.last_discovery_ts else None,
            "last_candidate_refresh": iso(self.last_candidate_ts) if self.last_candidate_ts else None,
            "last_error": self.last_error,
            "cash": self.account_cash(),
            "allocated_capital": self.allocated_capital(),
            "bot_equity": equity,
            "high_water_equity": high,
            "drawdown_pct": (high-equity)/high if high > 0 else 0.0,
            "pnl": pnl,
            "runtime": self.runtime(),
            "jev_budget": self._jev_budget(),
            "kalshi_rate": self.k.rate_stats(),
            "cf_feed": self.engine.live_feed_stats() if hasattr(self.engine, "live_feed_stats") else {},
            "consecutive_losses": int(self._state_get("consecutive_losses", "0") or 0),
            "tracked_markets": self.tracked_markets,
            "candidates": self.latest_candidates,
            "decisions": self.latest_decisions,
            "analyses": self.latest_analyses,
            "jev_scout": self.latest_scout,
            "jev_support_version": 1,
            "positions": self.positions(),
            "journal": self.journal(80),
            "discovery_counts": self.discovery_counts,
            "pipeline": dict(self.pipeline_stats),
            "position_monitor": dict(self.position_stats),
            "swing_forecast_learning": self.swing_forecasts.summary() if self.swing_forecasts else {},
            "live_books": {row["ticker"]: self.engine.market_stream.snapshot(row["ticker"])
                           for row in list(self.tracked_markets) if row.get("ticker")}
                          if hasattr(self.engine, "market_stream") else {},
        }
