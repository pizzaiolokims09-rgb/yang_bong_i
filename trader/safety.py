"""Runtime safety primitives for broker/API operations.

This module intentionally has no dependency on the strategy layer.  It is safe to
import from the KIS client, the broker adapters, and offline maintenance scripts.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Dict, Optional


class OrderStatus(str, Enum):
    INTENT = "INTENT"
    SUBMITTED = "SUBMITTED"
    ACCEPTED = "ACCEPTED"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    REJECTED = "REJECTED"
    CANCELLED = "CANCELLED"
    UNKNOWN = "UNKNOWN"


class TradingMode(str, Enum):
    SHADOW = "shadow"
    PAPER = "paper"
    LIVE = "live"


class ApiBudgetExceeded(RuntimeError):
    pass


def atomic_write_json(path: str | Path, payload: Any) -> None:
    """Write JSON with fsync + atomic replace so crashes cannot truncate state."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=target.name, suffix=".tmp", dir=target.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2, default=str)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, target)
    finally:
        try:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
        except OSError:
            pass


class TokenBucket:
    def __init__(self, rate: float, burst: int):
        self.rate = max(float(rate), 0.01)
        self.capacity = max(int(burst), 1)
        self.tokens = float(self.capacity)
        self.updated = time.monotonic()
        self.lock = threading.Lock()

    def acquire(self) -> None:
        while True:
            with self.lock:
                now = time.monotonic()
                self.tokens = min(
                    float(self.capacity),
                    self.tokens + (now - self.updated) * self.rate,
                )
                self.updated = now
                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return
                wait_for = (1.0 - self.tokens) / self.rate
            time.sleep(min(max(wait_for, 0.001), 1.0))


class SingleFlight:
    """Coalesce concurrent identical requests into one network call."""

    def __init__(self):
        self._lock = threading.Lock()
        self._calls: Dict[str, dict] = {}

    def run(self, key: str, fn: Callable[[], Any]) -> Any:
        with self._lock:
            call = self._calls.get(key)
            if call is None:
                call = {"event": threading.Event(), "value": None, "error": None}
                self._calls[key] = call
                leader = True
            else:
                leader = False
        if not leader:
            call["event"].wait()
            if call["error"] is not None:
                raise call["error"]
            return call["value"]
        try:
            call["value"] = fn()
            return call["value"]
        except BaseException as exc:
            call["error"] = exc
            raise
        finally:
            call["event"].set()
            with self._lock:
                self._calls.pop(key, None)


class TTLCache:
    def __init__(self, max_entries: int = 4096):
        self.max_entries = max_entries
        self._lock = threading.Lock()
        self._data: Dict[str, tuple[float, Any]] = {}

    def get(self, key: str) -> Any:
        with self._lock:
            item = self._data.get(key)
            if item is None:
                return None
            expires_at, value = item
            if expires_at < time.monotonic():
                self._data.pop(key, None)
                return None
            return value

    def put(self, key: str, value: Any, ttl: float) -> None:
        if ttl <= 0:
            return
        with self._lock:
            if len(self._data) >= self.max_entries:
                # Expiry-aware LRU is unnecessary here; bounded full eviction is safer.
                self._data.clear()
            self._data[key] = (time.monotonic() + ttl, value)


class ClosingSQLiteConnection(sqlite3.Connection):
    def __exit__(self, exc_type, exc_value, traceback):
        try:
            return super().__exit__(exc_type, exc_value, traceback)
        finally:
            self.close()


class ApiUsageLedger:
    """Append-only API usage ledger shared by KIS and Gemini."""

    def __init__(self, db_path: str = "data/journal.db"):
        self.db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        with self._connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS api_usage (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT NOT NULL,
                    provider TEXT NOT NULL,
                    endpoint TEXT,
                    model TEXT,
                    task TEXT,
                    attempted INTEGER NOT NULL DEFAULT 1,
                    success INTEGER NOT NULL DEFAULT 0,
                    http_status INTEGER,
                    input_tokens INTEGER NOT NULL DEFAULT 0,
                    output_tokens INTEGER NOT NULL DEFAULT 0,
                    thinking_tokens INTEGER NOT NULL DEFAULT 0,
                    estimated_cost_usd REAL NOT NULL DEFAULT 0,
                    actual_cost_usd REAL NOT NULL DEFAULT 0,
                    latency_ms REAL NOT NULL DEFAULT 0,
                    cache_hit INTEGER NOT NULL DEFAULT 0,
                    error_type TEXT,
                    metadata_json TEXT
                )
                """
            )

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.db_path, timeout=5, factory=ClosingSQLiteConnection
        )
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    def record(self, **fields: Any) -> None:
        row = {
            "timestamp": datetime.now().astimezone().isoformat(),
            "provider": fields.get("provider", "unknown"),
            "endpoint": fields.get("endpoint"),
            "model": fields.get("model"),
            "task": fields.get("task"),
            "attempted": int(fields.get("attempted", True)),
            "success": int(fields.get("success", False)),
            "http_status": fields.get("http_status"),
            "input_tokens": int(fields.get("input_tokens", 0) or 0),
            "output_tokens": int(fields.get("output_tokens", 0) or 0),
            "thinking_tokens": int(fields.get("thinking_tokens", 0) or 0),
            "estimated_cost_usd": float(fields.get("estimated_cost_usd", 0) or 0),
            "actual_cost_usd": float(fields.get("actual_cost_usd", 0) or 0),
            "latency_ms": float(fields.get("latency_ms", 0) or 0),
            "cache_hit": int(fields.get("cache_hit", False)),
            "error_type": fields.get("error_type"),
            "metadata_json": json.dumps(fields.get("metadata", {}), ensure_ascii=False),
        }
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO api_usage (
                    timestamp, provider, endpoint, model, task, attempted, success,
                    http_status, input_tokens, output_tokens, thinking_tokens,
                    estimated_cost_usd, actual_cost_usd, latency_ms, cache_hit,
                    error_type, metadata_json
                ) VALUES (
                    :timestamp, :provider, :endpoint, :model, :task, :attempted,
                    :success, :http_status, :input_tokens, :output_tokens,
                    :thinking_tokens, :estimated_cost_usd, :actual_cost_usd,
                    :latency_ms, :cache_hit, :error_type, :metadata_json
                )
                """,
                row,
            )


@dataclass(frozen=True)
class SafetyConfig:
    mode: TradingMode
    allow_new_entries: bool
    require_reconciliation: bool
    target_volatility: float = 0.08
    risk_per_position: float = 0.0035
    max_position_weight: float = 0.10
    max_gross_exposure: float = 0.80
    min_cash_weight: float = 0.20
    max_us_weight: float = 0.60
    max_kr_weight: float = 0.40
    max_sector_weight: float = 0.20
    max_positions: int = 8
    daily_loss_limit: float = 0.01
    weekly_loss_limit: float = 0.025
    mdd_reduce: float = 0.08
    mdd_lock: float = 0.10

    @classmethod
    def from_env(cls) -> "SafetyConfig":
        raw_mode = os.environ.get("TRADING_MODE", "shadow").strip().lower()
        try:
            mode = TradingMode(raw_mode)
        except ValueError:
            mode = TradingMode.SHADOW
        return cls(
            mode=mode,
            allow_new_entries=os.environ.get("ALLOW_NEW_ENTRIES", "false").lower() == "true",
            require_reconciliation=os.environ.get("REQUIRE_RECONCILIATION", "true").lower() == "true",
        )


class KisApiGovernor:
    """Central KIS limiter with a protected critical-call reserve."""

    def __init__(self, state_file: str = "data/kis_api_budget.json", ledger: Optional[ApiUsageLedger] = None):
        self.read_bucket = TokenBucket(
            float(os.environ.get("KIS_READ_RPS", "2")),
            int(os.environ.get("KIS_READ_BURST", "2")),
        )
        self.critical_bucket = TokenBucket(
            float(os.environ.get("KIS_CRITICAL_RPS", "1")), 1
        )
        self.daily_limit = int(os.environ.get("KIS_DAILY_REST_LIMIT", "1000"))
        self.critical_reserve = int(os.environ.get("KIS_CRITICAL_RESERVE", "100"))
        self.state_file = Path(state_file)
        self.ledger = ledger or ApiUsageLedger()
        self.cache = TTLCache()
        self.singleflight = SingleFlight()
        self._lock = threading.Lock()
        self._state = self._load_state()

    def _load_state(self) -> dict:
        today = date.today().isoformat()
        try:
            data = json.loads(self.state_file.read_text(encoding="utf-8"))
            if data.get("date") == today:
                return data
        except (OSError, ValueError, TypeError):
            pass
        return {"date": today, "total": 0, "market": 0, "critical": 0, "blocked": 0}

    def _reserve(self, request_class: str) -> None:
        with self._lock:
            today = date.today().isoformat()
            if self._state.get("date") != today:
                self._state = {"date": today, "total": 0, "market": 0, "critical": 0, "blocked": 0}
            market_limit = max(self.daily_limit - self.critical_reserve, 0)
            if self._state["total"] >= self.daily_limit:
                self._state["blocked"] += 1
                atomic_write_json(self.state_file, self._state)
                raise ApiBudgetExceeded("KIS daily REST hard limit reached")
            if request_class == "market" and self._state["market"] >= market_limit:
                self._state["blocked"] += 1
                atomic_write_json(self.state_file, self._state)
                raise ApiBudgetExceeded("KIS market-data budget exhausted; critical reserve preserved")
            self._state["total"] += 1
            self._state[request_class] = self._state.get(request_class, 0) + 1
            atomic_write_json(self.state_file, self._state)

    def before_request(self, request_class: str = "market") -> None:
        request_class = "critical" if request_class == "critical" else "market"
        self._reserve(request_class)
        if request_class == "critical":
            self.critical_bucket.acquire()
        else:
            self.read_bucket.acquire()

    @staticmethod
    def request_key(method: str, url: str, params: Optional[dict]) -> str:
        canonical = json.dumps(params or {}, sort_keys=True, separators=(",", ":"), default=str)
        return hashlib.sha256(f"{method}:{url}:{canonical}".encode()).hexdigest()

    def stats(self) -> dict:
        with self._lock:
            return dict(self._state)
