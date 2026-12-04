"""Idempotent order lifecycle engine.

It deliberately separates order acceptance from fills.  No caller may mutate a
position from an ACCEPTED response; only exact broker fills may do so.
"""
from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
import threading
import uuid
from dataclasses import asdict, replace
from datetime import datetime
from pathlib import Path
from typing import Iterable, Optional

from trader.broker import BrokerAdapter, BrokerFill, BrokerOrder, Reconciler
from trader.safety import ClosingSQLiteConnection, OrderStatus, SafetyConfig

logger = logging.getLogger("ssangbong.execution")

ACTIVE_STATUSES = {
    OrderStatus.INTENT.value,
    OrderStatus.SUBMITTED.value,
    OrderStatus.ACCEPTED.value,
    OrderStatus.PARTIALLY_FILLED.value,
    OrderStatus.UNKNOWN.value,
}


class ExecutionStore:
    def __init__(self, db_path: str = "data/journal.db"):
        self.db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._ensure_schema()

    def _connect(self):
        conn = sqlite3.connect(
            self.db_path, timeout=5, factory=ClosingSQLiteConnection
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    def _ensure_schema(self):
        with self._connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS orders (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    client_order_id TEXT NOT NULL UNIQUE,
                    broker_order_id TEXT,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    strategy_version TEXT NOT NULL,
                    signal_id TEXT,
                    market TEXT NOT NULL,
                    currency TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    side TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    limit_price REAL NOT NULL DEFAULT 0,
                    status TEXT NOT NULL,
                    reason TEXT,
                    raw_json TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS idx_orders_one_active_side
                ON orders(market, ticker, side)
                WHERE status IN ('INTENT','SUBMITTED','ACCEPTED','PARTIALLY_FILLED','UNKNOWN')
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS fills (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    filled_at TEXT NOT NULL,
                    broker_order_id TEXT NOT NULL,
                    market TEXT NOT NULL,
                    currency TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    side TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    price REAL NOT NULL,
                    fee REAL NOT NULL DEFAULT 0,
                    tax REAL NOT NULL DEFAULT 0,
                    fx_rate_krw REAL NOT NULL DEFAULT 1,
                    slippage REAL NOT NULL DEFAULT 0,
                    UNIQUE(broker_order_id, market, side, quantity, price, filled_at)
                )
                """
            )

    def create_intent(self, *, idempotency_key: str, strategy_version: str,
                      signal_id: str, market: str, currency: str, ticker: str,
                      side: str, quantity: int, price: float, reason: str) -> dict:
        now = datetime.now().astimezone().isoformat()
        client_order_id = str(uuid.uuid4())
        with self._lock, self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            existing = conn.execute(
                "SELECT * FROM orders WHERE idempotency_key=?", (idempotency_key,)
            ).fetchone()
            if existing:
                return dict(existing)
            active = conn.execute(
                """
                SELECT * FROM orders
                WHERE market=? AND ticker=? AND side=?
                  AND status IN ('INTENT','SUBMITTED','ACCEPTED','PARTIALLY_FILLED','UNKNOWN')
                """,
                (market, ticker, side),
            ).fetchone()
            if active:
                return dict(active)
            conn.execute(
                """
                INSERT INTO orders (
                    created_at, updated_at, client_order_id, broker_order_id,
                    idempotency_key, strategy_version, signal_id, market,
                    currency, ticker, side, quantity, limit_price, status,
                    reason, raw_json
                ) VALUES (?, ?, ?, '', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '{}')
                """,
                (
                    now, now, client_order_id, idempotency_key, strategy_version,
                    signal_id, market, currency, ticker, side, quantity, price,
                    OrderStatus.INTENT.value, reason,
                ),
            )
            row = conn.execute(
                "SELECT * FROM orders WHERE client_order_id=?", (client_order_id,)
            ).fetchone()
            return dict(row)

    def update_order(self, client_order_id: str, status: OrderStatus,
                     broker_order_id: str = "", raw: Optional[dict] = None) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                UPDATE orders SET updated_at=?, status=?, broker_order_id=?, raw_json=?
                WHERE client_order_id=?
                """,
                (
                    datetime.now().astimezone().isoformat(), status.value,
                    broker_order_id, json.dumps(raw or {}, ensure_ascii=False),
                    client_order_id,
                ),
            )

    def active_orders(self) -> list[dict]:
        placeholders = ",".join("?" for _ in ACTIVE_STATUSES)
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM orders WHERE status IN ({placeholders})",
                tuple(ACTIVE_STATUSES),
            ).fetchall()
            return [dict(row) for row in rows]

    def record_fill(self, fill: BrokerFill, currency: str, fee: float = 0,
                    tax: float = 0, fx_rate_krw: float = 1,
                    slippage: float = 0) -> bool:
        try:
            with self._lock, self._connect() as conn:
                conn.execute(
                    """
                    INSERT INTO fills (
                        filled_at, broker_order_id, market, currency, ticker,
                        side, quantity, price, fee, tax, fx_rate_krw, slippage
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        fill.filled_at, fill.order_id, fill.market, currency,
                        fill.ticker, fill.side, fill.quantity, fill.price,
                        fee, tax, fx_rate_krw, slippage,
                    ),
                )
            return True
        except sqlite3.IntegrityError:
            return False

    def filled_quantity(self, broker_order_id: str) -> int:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT COALESCE(SUM(quantity),0) AS qty FROM fills WHERE broker_order_id=?",
                (broker_order_id,),
            ).fetchone()
            return int(row["qty"] or 0)

    def record_observed_fill(self, fill: BrokerFill, currency: str, maximum: int) -> Optional[BrokerFill]:
        """Persist only the increment of a KIS cumulative order snapshot.

        A transaction makes restart/repeated polling safe. Delta price comes
        from cumulative notional, so a later average price cannot reprice old fills.
        """
        if not fill.raw.get('_cumulative'):
            if self.filled_quantity(fill.order_id) + fill.quantity > maximum:
                return None
            return fill if self.record_fill(fill, currency) else None
        with self._lock, self._connect() as conn:
            conn.execute('BEGIN IMMEDIATE')
            old = conn.execute('SELECT COALESCE(SUM(quantity),0), COALESCE(SUM(quantity*price),0) '
                'FROM fills WHERE broker_order_id=? AND market=? AND side=?',
                (fill.order_id, fill.market, fill.side)).fetchone()
            delta = fill.quantity - int(old[0])
            if delta <= 0 or fill.quantity > maximum:
                return None
            price = (fill.quantity * fill.price - float(old[1])) / delta
            if price <= 0:
                raise ValueError('cumulative fill notional regressed')
            # This endpoint supplies an order time and cumulative totals, not
            # each execution timestamp. Record the observation time explicitly.
            increment = replace(fill, quantity=delta, price=price,
                filled_at=datetime.now().astimezone().isoformat(),
                raw=dict(fill.raw, timestamp_source='observation', broker_order_time=fill.filled_at))
            conn.execute('INSERT INTO fills (filled_at,broker_order_id,market,currency,ticker,side,quantity,price) '
                'VALUES (?,?,?,?,?,?,?,?)', (increment.filled_at, increment.order_id, increment.market,
                currency, increment.ticker, increment.side, increment.quantity, increment.price))
            return increment

    def settle_from_broker_position(self, broker_order_id: str, raw: dict) -> bool:
        """Close an accepted demo order only after independent broker evidence.

        KIS VTS can omit a same-day conclusion row.  This is not a synthetic
        fill: callers must first prove the entire expected position delta from
        a fresh balance response and retain that response in ``raw``.
        """
        with self._lock, self._connect() as conn:
            result = conn.execute(
                """
                UPDATE orders
                SET updated_at=?, status=?, raw_json=?
                WHERE broker_order_id=?
                  AND status IN ('INTENT','SUBMITTED','ACCEPTED','PARTIALLY_FILLED','UNKNOWN')
                """,
                (
                    datetime.now().astimezone().isoformat(), OrderStatus.FILLED.value,
                    json.dumps(raw, ensure_ascii=False), broker_order_id,
                ),
            )
            return result.rowcount == 1


class ExecutionEngine:
    def __init__(self, broker: BrokerAdapter, config: Optional[SafetyConfig] = None,
                 store: Optional[ExecutionStore] = None):
        self.broker = broker
        self.config = config or SafetyConfig.from_env()
        self.store = store or ExecutionStore()
        self.reconciler = Reconciler(broker, self.store.db_path)
        self.reconciliation_ok = not self.config.require_reconciliation
        self._lock = threading.RLock()

    @staticmethod
    def idempotency_key(strategy_version: str, signal_id: str, ticker: str,
                        side: str) -> str:
        raw = f"{strategy_version}|{signal_id}|{ticker}|{side}".encode()
        return hashlib.sha256(raw).hexdigest()

    def reconcile(self, internal_positions: dict, trigger: str) -> dict:
        event = self.reconciler.reconcile(internal_positions, trigger)
        self.reconciliation_ok = bool(event["matched"])
        return event

    def submit(self, *, strategy_version: str, signal_id: str, ticker: str,
               side: str, quantity: int, price: float = 0, currency: str = "KRW",
               reason: str = "", is_new_entry: bool = True) -> BrokerOrder:
        with self._lock:
            key = self.idempotency_key(strategy_version, signal_id, ticker, side)
            intent = self.store.create_intent(
                idempotency_key=key,
                strategy_version=strategy_version,
                signal_id=signal_id,
                market=self.broker.market,
                currency=currency,
                ticker=ticker,
                side=side,
                quantity=quantity,
                price=price,
                reason=reason,
            )
            if intent["status"] != OrderStatus.INTENT.value:
                try:
                    status = OrderStatus(intent["status"])
                except ValueError:
                    status = OrderStatus.UNKNOWN
                return BrokerOrder(
                    intent.get("broker_order_id", ""), self.broker.market, ticker,
                    side, intent["quantity"], status,
                    {"reason": "idempotent replay or active order"}, key,
                )
            client_id = intent["client_order_id"]
            if self.config.mode.value == "shadow":
                self.store.update_order(client_id, OrderStatus.CANCELLED, raw={"shadow": True})
                return BrokerOrder(
                    "", self.broker.market, ticker, side, quantity,
                    OrderStatus.CANCELLED, {"shadow": True}, key,
                )
            if is_new_entry and not self.config.allow_new_entries:
                self.store.update_order(client_id, OrderStatus.REJECTED,
                                        raw={"reason": "entries disabled"})
                return BrokerOrder(
                    "", self.broker.market, ticker, side, quantity,
                    OrderStatus.REJECTED, {"reason": "entries disabled"}, key,
                )
            if is_new_entry and self.config.require_reconciliation and not self.reconciliation_ok:
                self.store.update_order(client_id, OrderStatus.REJECTED,
                                        raw={"reason": "reconciliation required"})
                return BrokerOrder(
                    "", self.broker.market, ticker, side, quantity,
                    OrderStatus.REJECTED, {"reason": "reconciliation required"}, key,
                )
            self.store.update_order(client_id, OrderStatus.SUBMITTED)
            try:
                broker_order = self.broker.submit_order(
                    ticker, side, quantity, price, key
                )
            except Exception as exc:
                broker_order = BrokerOrder(
                    "", self.broker.market, ticker, side, quantity,
                    OrderStatus.UNKNOWN, {"error": type(exc).__name__}, key,
                )
            self.store.update_order(
                client_id, broker_order.status, broker_order.order_id,
                broker_order.raw,
            )
            return broker_order

    def poll_fills(self, force_refresh: bool = False) -> list[BrokerFill]:
        """Accept only exact order-id/market/ticker/side matches."""
        active = self.store.active_orders()
        by_order = {
            row["broker_order_id"]: row
            for row in active
            if row.get("broker_order_id")
        }
        accepted: list[BrokerFill] = []
        fills = (
            self.broker.list_fills(force_refresh=True)
            if force_refresh
            else self.broker.list_fills()
        )
        for fill in fills:
            order = by_order.get(fill.order_id)
            if not order:
                continue
            if (
                order["market"] != fill.market
                or order["ticker"] != fill.ticker
                or order["side"] != fill.side
            ):
                logger.critical("fill mismatch ignored: order=%s fill=%s", order, asdict(fill))
                continue
            increment = self.store.record_observed_fill(fill, order['currency'], int(order['quantity']))
            if increment:
                accepted.append(increment)
            total = self.store.filled_quantity(fill.order_id)
            status = (
                OrderStatus.FILLED
                if total >= int(order["quantity"])
                else OrderStatus.PARTIALLY_FILLED
            )
            self.store.update_order(order["client_order_id"], status, fill.order_id, fill.raw)
        return accepted
