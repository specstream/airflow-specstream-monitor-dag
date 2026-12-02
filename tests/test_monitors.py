import os
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent / "dags")]

from mock_lists import ListsMock  # noqa: E402

import specstream_monitors as sm  # noqa: E402


class MonitorsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mock = ListsMock().__enter__()
        os.environ["SPECSTREAM_API_BASE"] = cls.mock.base

    @classmethod
    def tearDownClass(cls):
        cls.mock.__exit__(None, None, None)

    def setUp(self):
        self.mock.calls.clear()
        os.environ["SPECSTREAM_API_KEY"] = "test-key"

    def test_eight_monitors(self):
        self.assertEqual(len(sm.MONITORS), 8)
        tiers = sm.monitor_tiers()
        self.assertEqual(len(tiers), 16)
        self.assertEqual({t["monitor"] for t in tiers}, set(sm.MONITORS))
        self.assertTrue(all("Authorization" not in c["headers"] for c in self.mock.calls), "the tiers need no key")
        first = tiers[0]
        self.assertEqual(first["monthly_usd"], 199.0)
        self.assertIsNone(first["checkout_url"])
        self.assertEqual(first["cadence"], "weekly")

    def test_price_only_by_default(self):
        got = sm.list_rows("/data/carriers/new")
        self.assertEqual(got["rows"], [])
        self.assertEqual(got["spent_cents"], 0)
        self.assertEqual(got["priced"]["new_rows_waiting"], 3)
        self.assertEqual(got["priced"]["price_cents_all"], 15)
        self.assertEqual(self.mock.calls[0]["params"]["max_cents"], "0")
        self.assertEqual(self.mock.calls[0]["params"]["new_only"], "true")

    def test_rows_follow_the_cursor_within_budget(self):
        got = sm.list_rows("/data/carriers/new", max_cents=100)
        self.assertEqual([r["_id"] for r in got["rows"]], ["r1", "r2", "r3"])
        self.assertEqual(got["spent_cents"], 15)
        self.assertEqual([c["params"]["max_cents"] for c in self.mock.calls], ["100", "90"])
        self.assertEqual(got["rows"][0]["Phone"], "")

    def test_budget_stops_the_pull(self):
        got = sm.list_rows("/data/carriers/new", max_cents=10)
        self.assertEqual(len(got["rows"]), 2)
        self.assertEqual(got["spent_cents"], 10)
        self.assertEqual(len(self.mock.calls), 1)

    def test_rows_need_a_key(self):
        del os.environ["SPECSTREAM_API_KEY"]
        with self.assertRaises(sm.ss.SpecStreamError) as caught:
            sm.list_rows("/data/carriers/new")
        self.assertEqual(caught.exception.status, 401)

    def test_search_rows(self):
        got = sm.search_rows(["acme trucking", "acme trucking", " ", "nothing new", "nulls"])
        self.assertEqual([r["rank"] for r in got if r["q"] == "acme trucking"], [1, 2, 3])
        self.assertEqual([r for r in got if r["q"] == "nothing new"], [])
        self.assertIsNone([r for r in got if r["q"] == "nulls"][0]["published"])
        self.assertEqual(len([c for c in self.mock.calls if c["path"] == "/v1/web-search"]), 3)


if __name__ == "__main__":
    unittest.main()
