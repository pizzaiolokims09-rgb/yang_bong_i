import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from trader.kis_client import KISClient
from trader.safety import ApiUsageLedger, ClosingSQLiteConnection, KisApiGovernor


class FakeResponse:
    def __init__(self, status, data):
        self.status_code = status
        self._data = data
        self.ok = 200 <= status < 300

    def json(self):
        return self._data


class TestGovernedRequest(unittest.TestCase):
    def make_client(self, tmp):
        client = object.__new__(KISClient)
        ledger = ApiUsageLedger(str(Path(tmp) / "journal.db"))
        client.governor = KisApiGovernor(str(Path(tmp) / "budget.json"), ledger)
        client.governor.read_bucket.acquire = lambda: None
        client.governor.critical_bucket.acquire = lambda: None
        client._api_error_count = 0
        return client

    def test_500_and_429_are_recorded(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = self.make_client(tmp)
            with mock.patch("trader.kis_client.requests.request", side_effect=[
                FakeResponse(500, {"error": "server"}),
                FakeResponse(429, {"error": "rate"}),
            ]):
                self.assertIsNone(client._safe_request("GET", "https://kis/first"))
                self.assertEqual(client._last_failure_code, 'HTTP_500')
                self.assertIsNone(client._safe_request("GET", "https://kis/second"))
                self.assertEqual(client._last_failure_code, 'HTTP_429')
            with sqlite3.connect(
                str(Path(tmp) / "journal.db"), factory=ClosingSQLiteConnection
            ) as conn:
                rows = conn.execute(
                    "SELECT http_status,success FROM api_usage ORDER BY id"
                ).fetchall()
            self.assertEqual(rows, [(500, 0), (429, 0)])

    def test_successful_identical_get_uses_cache(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = self.make_client(tmp)
            request = mock.Mock(return_value=FakeResponse(200, {"output": {"v": 1}}))
            with mock.patch("trader.kis_client.requests.request", request):
                first = client._safe_request(
                    "GET", "https://kis/inquire-price", params={"ticker": "A"},
                    _cache_ttl=10,
                )
                second = client._safe_request(
                    "GET", "https://kis/inquire-price", params={"ticker": "A"},
                    _cache_ttl=10,
                )
            self.assertEqual(first, second)
            self.assertEqual(request.call_count, 1)


if __name__ == "__main__":
    unittest.main()
