"""Broker contracts and KIS market-specific adapters.

The strategy layer talks to this interface instead of interpreting raw KIS JSON.
"""
from __future__ import annotations

import json
import logging
import math
import os
import sqlite3
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo

from trader.safety import ClosingSQLiteConnection, OrderStatus

logger = logging.getLogger("ssangbong.broker")


@dataclass(frozen=True)
class BrokerOrder:
    order_id: str
    market: str
    ticker: str
    side: str
    quantity: int
    status: OrderStatus
    raw: dict
    idempotency_key: str = ""


@dataclass(frozen=True)
class BrokerFill:
    order_id: str
    market: str
    ticker: str
    side: str
    quantity: int
    price: float
    filled_at: str
    raw: dict


@dataclass(frozen=True)
class BrokerPosition:
    market: str
    ticker: str
    quantity: int
    average_price: float
    currency: str


class BrokerAdapter(ABC):
    market: str

    @abstractmethod
    def submit_order(self, ticker: str, side: str, quantity: int, price: float,
                     idempotency_key: str) -> BrokerOrder:
        raise NotImplementedError

    @abstractmethod
    def cancel_order(self, order_id: str, ticker: str, quantity: int) -> BrokerOrder:
        raise NotImplementedError

    @abstractmethod
    def get_order(self, order_id: str) -> Optional[BrokerOrder]:
        raise NotImplementedError

    @abstractmethod
    def list_fills(self, force_refresh: bool = False) -> List[BrokerFill]:
        raise NotImplementedError

    @abstractmethod
    def list_positions(self, force_refresh: bool = False) -> List[BrokerPosition]:
        raise NotImplementedError

    @abstractmethod
    def get_cash(self) -> Dict[str, float]:
        raise NotImplementedError


def _first(row: dict, *keys: str, default=""):
    for key in keys:
        value = row.get(key)
        if value not in (None, ""):
            return value
    return default


class KISDomesticBroker(BrokerAdapter):
    market = "KR"

    def __init__(self, client):
        self.client = client

    def get_quote(self, ticker: str) -> dict:
        return self.client.get_quote(ticker)

    def list_open_orders(self) -> list:
        rows = self.client.get_unfilled_orders(force_refresh=True)
        if rows is None:
            raise RuntimeError('open-order inquiry failed; state unknown')
        return rows

    def submit_order(self, ticker: str, side: str, quantity: int, price: float,
                     idempotency_key: str) -> BrokerOrder:
        result = self.client.place_order(ticker, side, quantity, int(price))
        raw_status = result.get("status", OrderStatus.UNKNOWN.value)
        try:
            status = OrderStatus(raw_status)
        except ValueError:
            status = OrderStatus.UNKNOWN
        return BrokerOrder(
            order_id=str(result.get("order_no", "") or ""),
            market=self.market,
            ticker=ticker,
            side=side,
            quantity=int(quantity),
            status=status,
            raw=result,
            idempotency_key=idempotency_key,
        )

    def cancel_order(self, order_id: str, ticker: str, quantity: int) -> BrokerOrder:
        result = self.client.cancel_order(order_id, ticker, quantity)
        raw_status = result.get("status", OrderStatus.UNKNOWN.value)
        try:
            status = OrderStatus(raw_status)
        except ValueError:
            status = OrderStatus.UNKNOWN
        return BrokerOrder(order_id, self.market, ticker, "CANCEL", quantity, status, result)

    def list_fills(self, force_refresh: bool = False) -> List[BrokerFill]:
        fills: List[BrokerFill] = []
        for row in self.client.get_conclusions(force_refresh=force_refresh):
            order_id = str(_first(row, "odno", "ODNO", "odno1", default=""))
            ticker = str(_first(row, "pdno", "PDNO", default=""))
            side_code = str(_first(row, "sll_buy_dvsn_cd", "SLL_BUY_DVSN_CD", default=""))
            if side_code not in {"02", "2", "BUY", "01", "1", "SELL"}:
                raise ValueError('invalid fill side in broker response')
            side = "BUY" if side_code in {"02", "2", "BUY"} else "SELL"
            cumulative = any(k in row for k in ('tot_ccld_qty', 'TOT_CCLD_QTY'))
            try:
                # KIS daily order history is cumulative; ExecutionStore computes
                # the increment transactionally before positions can use it.
                quantity = int(float(_first(
                    row, *(('tot_ccld_qty', 'TOT_CCLD_QTY') if cumulative else ('ccld_qty', 'CCLD_QTY')), default=0
                ) or 0))
                price = float(_first(
                    row, *(('avg_prvs', 'AVG_PRVS') if cumulative else ('ccld_unpr', 'CCLD_UNPR')), default=0
                ) or 0)
            except (TypeError, ValueError):
                raise ValueError('invalid fill quantity or price') from None
            if not (order_id and ticker and quantity > 0):
                continue
            if not math.isfinite(price) or price <= 0:
                raise ValueError('invalid fill price')
            filled_at = str(_first(
                row, "ord_tmd", "ORD_TMD", "ccld_time", "CCLD_TIME",
                default="",
            ))
            order_date = str(_first(row, 'ord_dt', 'ORD_DT', default=datetime.now().strftime('%Y%m%d')))
            try:
                filled_at = datetime.strptime(order_date + filled_at, '%Y%m%d%H%M%S').replace(
                    tzinfo=ZoneInfo('Asia/Seoul')).isoformat()
            except ValueError:
                raise ValueError('broker order timestamp missing or invalid') from None
            fills.append(BrokerFill(
                order_id=order_id,
                market=self.market,
                ticker=ticker,
                side=side,
                quantity=quantity,
                price=price,
                filled_at=filled_at,
                raw=dict(row, _cumulative=cumulative),
            ))
        return fills

    def get_order(self, order_id: str) -> Optional[BrokerOrder]:
        matching = [row for row in self.client.get_conclusions(force_refresh=True)
                    if str(_first(row, 'odno', 'ODNO')) == str(order_id)]
        if not matching:
            return None
        row = matching[0]
        requested = int(float(_first(row, 'ord_qty', 'ORD_QTY', default=0)))
        filled = int(float(_first(row, 'tot_ccld_qty', 'TOT_CCLD_QTY', default=0)))
        remaining = int(float(_first(row, 'rmn_qty', 'RMN_QTY', default=max(requested-filled, 0))))
        status = (OrderStatus.FILLED if requested > 0 and filled >= requested
                  else OrderStatus.PARTIALLY_FILLED if filled > 0 else OrderStatus.ACCEPTED)
        if remaining == 0 and filled < requested:
            status = OrderStatus.CANCELLED
        side_code = str(_first(row, 'sll_buy_dvsn_cd', 'SLL_BUY_DVSN_CD'))
        return BrokerOrder(
            order_id=str(order_id),
            market=self.market,
            ticker=str(_first(row, 'pdno', 'PDNO')),
            side='BUY' if side_code in {'02', '2', 'BUY'} else 'SELL',
            quantity=requested,
            status=status,
            raw={'filled_quantity': filled, 'remaining_quantity': remaining},
        )

    def list_positions(self, force_refresh: bool = False) -> List[BrokerPosition]:
        result = self.client.get_balance(force_refresh=force_refresh)
        positions: List[BrokerPosition] = []
        for row in result.get("output1", []) or []:
            ticker = str(_first(row, "pdno", "PDNO", default=""))
            try:
                quantity = int(float(_first(row, "hldg_qty", "HLDG_QTY", default=0) or 0))
                avg_price = float(_first(row, "pchs_avg_pric", "PCHS_AVG_PRIC", default=0) or 0)
            except (TypeError, ValueError):
                raise ValueError('invalid broker position quantity or price') from None
            if not math.isfinite(avg_price) or quantity < 0 or (quantity and avg_price <= 0):
                raise ValueError('invalid broker position')
            if ticker and quantity != 0:
                positions.append(BrokerPosition(self.market, ticker, quantity, avg_price, "KRW"))
        return positions

    def get_cash(self, force_refresh: bool = False) -> Dict[str, float]:
        result = self.client.get_balance(force_refresh=force_refresh)
        summary = (result.get("output2") or [{}])[0]
        values = {}
        for key in ("dnca_tot_amt", "nxdy_excc_amt", "prvs_rcdl_excc_amt"):
            try:
                values[key] = float(summary.get(key, 0) or 0)
            except (TypeError, ValueError):
                values[key] = 0.0
        values["currency"] = "KRW"
        return values


class KISUSBroker(BrokerAdapter):
    """US adapter boundary. Demo remains shadow-only until KIS support is verified."""

    market = "US"

    def __init__(self, client):
        self.client = client
        self.shadow_only = getattr(client, "env", "demo") == "demo" or (
            os.environ.get("ENABLE_KIS_US_ORDERS", "false").lower() != "true"
        )

    def submit_order(self, ticker: str, side: str, quantity: int, price: float,
                     idempotency_key: str) -> BrokerOrder:
        return BrokerOrder(
            "", self.market, ticker, side, quantity, OrderStatus.REJECTED,
            {"reason": "KIS US adapter is shadow-only until account capability is verified"},
            idempotency_key,
        )

    def cancel_order(self, order_id: str, ticker: str, quantity: int) -> BrokerOrder:
        return BrokerOrder(order_id, self.market, ticker, "CANCEL", quantity,
                           OrderStatus.REJECTED, {"reason": "shadow-only"})

    def get_order(self, order_id: str) -> Optional[BrokerOrder]:
        return None

    def list_fills(self, force_refresh: bool = False) -> List[BrokerFill]:
        return []

    def list_positions(self, force_refresh: bool = False) -> List[BrokerPosition]:
        return []

    def get_cash(self) -> Dict[str, float]:
        return {"currency": "USD", "available": 0.0}


class Reconciler:
    def __init__(self, broker: BrokerAdapter, db_path: str = "data/journal.db"):
        self.broker = broker
        self.db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(db_path, factory=ClosingSQLiteConnection) as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS reconciliation_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT NOT NULL,
                    market TEXT NOT NULL,
                    trigger TEXT NOT NULL,
                    matched INTEGER NOT NULL,
                    internal_json TEXT NOT NULL,
                    broker_json TEXT NOT NULL,
                    differences_json TEXT NOT NULL
                )
                """
            )

    def reconcile(self, internal_positions: Dict[str, dict], trigger: str) -> dict:
        internal = {
            ticker: {
                "quantity": int(pos.get("quantity", 0) or 0),
                "average_price": float(pos.get("entry_price", 0) or 0),
            }
            for ticker, pos in internal_positions.items()
            if int(pos.get("quantity", 0) or 0) != 0
        }
        broker = {
            pos.ticker: {"quantity": pos.quantity, "average_price": pos.average_price}
            for pos in self.broker.list_positions()
        }
        differences = []
        for ticker in sorted(set(internal) | set(broker)):
            left = internal.get(ticker, {"quantity": 0, "average_price": 0})
            right = broker.get(ticker, {"quantity": 0, "average_price": 0})
            qty_mismatch = left["quantity"] != right["quantity"]
            price_mismatch = (
                left["quantity"] != 0 and right["quantity"] != 0
                and abs(left["average_price"] - right["average_price"])
                > max(1.0, abs(right["average_price"]) * 0.001)
            )
            if qty_mismatch or price_mismatch:
                differences.append({"ticker": ticker, "internal": left, "broker": right})
        event = {
            "timestamp": datetime.now().astimezone().isoformat(),
            "market": self.broker.market,
            "trigger": trigger,
            "matched": not differences,
            "internal": internal,
            "broker": broker,
            "differences": differences,
        }
        with sqlite3.connect(
            self.db_path, timeout=5, factory=ClosingSQLiteConnection
        ) as conn:
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute(
                """
                INSERT INTO reconciliation_events (
                    timestamp, market, trigger, matched, internal_json,
                    broker_json, differences_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event["timestamp"], event["market"], trigger, int(event["matched"]),
                    json.dumps(internal, ensure_ascii=False),
                    json.dumps(broker, ensure_ascii=False),
                    json.dumps(differences, ensure_ascii=False),
                ),
            )
        if differences:
            logger.critical("[Reconcile] %s mismatch: %s", trigger, differences)
        else:
            logger.info("[Reconcile] %s matched", trigger)
        return event
