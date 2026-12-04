import os
import tempfile
import threading
import time
import unittest
from dataclasses import replace
from pathlib import Path
from unittest import mock

from trader.broker import BrokerAdapter, BrokerFill, BrokerOrder, BrokerPosition, Reconciler
from trader.execution import ExecutionEngine, ExecutionStore
from trader.kis_client import KISClient
from trader.safety import (
    ApiBudgetExceeded,
    ApiUsageLedger,
    KisApiGovernor,
    OrderStatus,
    SafetyConfig,
    SingleFlight,
    TradingMode,
)


class FakeBroker(BrokerAdapter):
    market = "KR"

    def __init__(self):
        self.submit_count = 0
        self.next_status = OrderStatus.ACCEPTED
        self.fills = []
        self.positions = []

    def submit_order(self, ticker, side, quantity, price, idempotency_key):
        self.submit_count += 1
        order_id = "O-1" if self.next_status == OrderStatus.ACCEPTED else ""
        return BrokerOrder(order_id, "KR", ticker, side, quantity,
                           self.next_status, {}, idempotency_key)

    def cancel_order(self, order_id, ticker, quantity):
        return BrokerOrder(order_id, "KR", ticker, "CANCEL", quantity,
                           OrderStatus.CANCELLED, {})

    def get_order(self, order_id):
        return None

    def list_fills(self):
        return list(self.fills)

    def list_positions(self):
        return list(self.positions)

    def get_cash(self):
        return {"currency": "KRW", "available": 1_000_000}


def paper_config(**changes):
    base = SafetyConfig(
        mode=TradingMode.PAPER,
        allow_new_entries=True,
        require_reconciliation=False,
    )
    return replace(base, **changes)


class TestSingleFlight(unittest.TestCase):
    def test_concurrent_identical_requests_execute_once(self):
        flight = SingleFlight()
        counter = {"value": 0}
        lock = threading.Lock()
        results = []

        def work():
            with lock:
                counter["value"] += 1
            time.sleep(0.03)
            return 42

        threads = [threading.Thread(target=lambda: results.append(flight.run("k", work)))
                   for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(counter["value"], 1)
        self.assertEqual(results, [42] * 8)


class TestKisGovernor(unittest.TestCase):
    def test_market_budget_preserves_critical_reserve(self):
        with tempfile.TemporaryDirectory() as tmp:
            ledger = ApiUsageLedger(str(Path(tmp) / "journal.db"))
            governor = KisApiGovernor(str(Path(tmp) / "budget.json"), ledger)
            governor.daily_limit = 3
            governor.critical_reserve = 1
            governor.read_bucket.acquire = lambda: None
            governor.critical_bucket.acquire = lambda: None
            governor.before_request("market")
            governor.before_request("market")
            with self.assertRaises(ApiBudgetExceeded):
                governor.before_request("market")
            governor.before_request("critical")
            with self.assertRaises(ApiBudgetExceeded):
                governor.before_request("critical")
            self.assertEqual(governor.stats()["total"], 3)


class TestStrictKisOrder(unittest.TestCase):
    def make_client(self, response):
        client = object.__new__(KISClient)
        client.env = "demo"
        client.trade_account_no = "masked"
        client.account_pd = "01"
        client.trade_base_url = "https://example.invalid"
        client._hashkey = mock.Mock(return_value="hash")
        client._headers = mock.Mock(return_value={})
        client._safe_request = mock.Mock(return_value=response)
        return client

    def test_business_error_is_rejected(self):
        client = self.make_client({"rt_cd": "1", "msg1": "rejected"})
        with mock.patch.dict(os.environ, {"TRADING_MODE": "paper"}):
            result = client.place_order("005930", "BUY", 1, 0)
        self.assertEqual(result["status"], OrderStatus.REJECTED.value)
        self.assertFalse(result["order_no"])

    def test_empty_order_number_is_unknown(self):
        client = self.make_client({"rt_cd": "0", "output": {"ODNO": ""}})
        with mock.patch.dict(os.environ, {"TRADING_MODE": "paper"}):
            result = client.place_order("005930", "BUY", 1, 0)
        self.assertEqual(result["status"], OrderStatus.UNKNOWN.value)

    def test_valid_business_response_is_accepted(self):
        client = self.make_client({"rt_cd": "0", "output": {"ODNO": "123"}})
        with mock.patch.dict(os.environ, {"TRADING_MODE": "paper"}):
            result = client.place_order("005930", "BUY", 1, 0)
        self.assertEqual(result["status"], OrderStatus.ACCEPTED.value)
        self.assertEqual(result["order_no"], "123")

    def test_market_order_uses_market_order_code_and_zero_price(self):
        client = self.make_client({"rt_cd": "0", "output": {"ODNO": "123"}})
        with mock.patch.dict(os.environ, {"TRADING_MODE": "paper"}):
            client.place_order("005930", "SELL", 1, 0)
        body = client._safe_request.call_args.kwargs["json"]
        self.assertEqual(body["ORD_DVSN"], "01")
        self.assertEqual(body["ORD_UNPR"], "0")

    def test_limit_order_uses_limit_order_code(self):
        client = self.make_client({"rt_cd": "0", "output": {"ODNO": "123"}})
        with mock.patch.dict(os.environ, {"TRADING_MODE": "paper"}):
            client.place_order("005930", "SELL", 1, 1000)
        self.assertEqual(client._safe_request.call_args.kwargs["json"]["ORD_DVSN"], "00")

    def test_timeout_is_unknown(self):
        client = self.make_client(None)
        with mock.patch.dict(os.environ, {"TRADING_MODE": "paper"}):
            result = client.place_order("005930", "BUY", 1, 0)
        self.assertEqual(result["status"], OrderStatus.UNKNOWN.value)

    def test_place_order_does_not_call_deprecated_hashkey(self):
        client = self.make_client({"rt_cd": "0", "output": {"ODNO": "999"}})
        client._hashkey = mock.Mock(side_effect=AssertionError("deprecated hashkey must not be called"))
        with mock.patch.dict(os.environ, {"TRADING_MODE": "paper"}):
            result = client.place_order("005930", "BUY", 1, 0)
        self.assertEqual(result["status"], OrderStatus.ACCEPTED.value)
        self.assertEqual(result["order_no"], "999")
        self.assertNotIn("hashkey", client._safe_request.call_args.kwargs["headers"])

    def test_account_pages_retries_transient_http_500(self):
        client = self.make_client(None)
        client._last_failure_code = "HTTP_500"
        calls = {"n": 0}
        def fake_req(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                client._last_failure_code = "HTTP_500"
                return None
            client._last_failure_code = ""
            return {"rt_cd": "0", "output1": [], "output2": [{"dnca_tot_amt": "1000"}], "_tr_cont": ""}
        client._safe_request = mock.Mock(side_effect=fake_req)
        with mock.patch("trader.kis_client.time.sleep"):
            res = client._account_pages("inquire-balance", "TTTC8434R", {}, True)
        self.assertEqual(calls["n"], 2)
        self.assertEqual(res["rt_cd"], "0")


class TestExecutionEngine(unittest.TestCase):
    def test_broker_position_settlement_closes_only_an_active_order(self):
        with tempfile.TemporaryDirectory() as tmp:
            broker = FakeBroker()
            store = ExecutionStore(str(Path(tmp) / "journal.db"))
            engine = ExecutionEngine(broker, paper_config(), store)
            order = engine.submit(
                strategy_version="v1", signal_id="s1", ticker="005930",
                side="BUY", quantity=1,
            )
            self.assertTrue(store.settle_from_broker_position(
                order.order_id, {"settlement_source": "fresh_broker_position"}
            ))
            self.assertEqual(store.active_orders(), [])
            self.assertFalse(store.settle_from_broker_position(order.order_id, {}))

    def test_unknown_order_is_idempotent_and_blocks_same_side(self):
        with tempfile.TemporaryDirectory() as tmp:
            broker = FakeBroker()
            broker.next_status = OrderStatus.UNKNOWN
            store = ExecutionStore(str(Path(tmp) / "journal.db"))
            engine = ExecutionEngine(broker, paper_config(), store)
            first = engine.submit(
                strategy_version="v1", signal_id="s1", ticker="005930",
                side="BUY", quantity=1,
            )
            second = engine.submit(
                strategy_version="v1", signal_id="s1", ticker="005930",
                side="BUY", quantity=1,
            )
            third = engine.submit(
                strategy_version="v1", signal_id="s2", ticker="005930",
                side="BUY", quantity=1,
            )
            self.assertEqual(first.status, OrderStatus.UNKNOWN)
            self.assertEqual(second.status, OrderStatus.UNKNOWN)
            self.assertEqual(third.status, OrderStatus.UNKNOWN)
            self.assertEqual(broker.submit_count, 1)

    def test_exact_partial_fills_transition_to_filled(self):
        with tempfile.TemporaryDirectory() as tmp:
            broker = FakeBroker()
            store = ExecutionStore(str(Path(tmp) / "journal.db"))
            engine = ExecutionEngine(broker, paper_config(), store)
            order = engine.submit(
                strategy_version="v1", signal_id="s1", ticker="005930",
                side="BUY", quantity=5,
            )
            broker.fills = [
                BrokerFill("wrong", "KR", "005930", "BUY", 5, 100, "t0", {}),
                BrokerFill(order.order_id, "KR", "000660", "BUY", 5, 100, "t1", {}),
                BrokerFill(order.order_id, "KR", "005930", "BUY", 2, 100, "t2", {}),
            ]
            accepted = engine.poll_fills()
            self.assertEqual(len(accepted), 1)
            self.assertEqual(store.active_orders()[0]["status"], OrderStatus.PARTIALLY_FILLED.value)
            broker.fills.append(
                BrokerFill(order.order_id, "KR", "005930", "BUY", 3, 101, "t3", {})
            )
            engine.poll_fills()
            self.assertEqual(store.active_orders(), [])
            self.assertEqual(store.filled_quantity(order.order_id), 5)

    def test_reconciliation_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            broker = FakeBroker()
            broker.positions = [BrokerPosition("KR", "005930", 2, 100, "KRW")]
            reconciler = Reconciler(broker, str(Path(tmp) / "journal.db"))
            event = reconciler.reconcile({}, "test")
            self.assertFalse(event["matched"])
            self.assertEqual(event["differences"][0]["ticker"], "005930")


if __name__ == "__main__":
    unittest.main()
