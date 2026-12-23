from concurrent.futures import ThreadPoolExecutor
import os
import unittest
from unittest.mock import patch
from uuid import uuid4

from a4.model import Record, canonical, fixture, key
from a4.store import apply_effect, connect, process
from a4.toolkit import inspect


@unittest.skipUnless(os.getenv("A4_DB_INTEGRATION") == "1", "requires isolated native PostgreSQL")
class StoreTests(unittest.TestCase):
    def setUp(self):
        self.run = f"db-{uuid4().hex[:12]}"

    def record(self, n):
        event = fixture(self.run, n)
        return Record("fixture", 0, n, key(event), canonical(event))

    def apply(self, record, role="analytics"):
        with connect() as conn:
            return process(conn, record, role, "db-test")

    def test_rollback_of_dedup_ledger_and_total_after_mid_transaction_error(self):
        def fail_after_effect(*args):
            apply_effect(*args)
            raise RuntimeError("injected transaction failure")

        with patch("a4.store.apply_effect", fail_after_effect):
            with self.assertRaises(RuntimeError):
                self.apply(self.record(1))
        self.assertFalse(any(inspect(self.run).values()))
        self.assertEqual(self.apply(self.record(1)), "applied")
        self.assertEqual(len(inspect(self.run)["results"]), 1)

    def test_parallel_dedup_and_locked_aggregate(self):
        with ThreadPoolExecutor(max_workers=8) as pool:
            outcomes = list(pool.map(self.apply, [self.record(n) for n in range(1, 17)] * 2))
        self.assertEqual(outcomes.count("applied"), 16)
        self.assertEqual(outcomes.count("duplicate"), 16)
        self.assertEqual(inspect(self.run)["totals"],
                         [{"account_id": f"{self.run}-one", "event_count": 16, "net_minor": "8"}])

    def test_wrong_key_quarantine_is_idempotent_on_replay(self):
        record = self.record(1)
        record = Record(f"fixture-{self.run}", 0, record.offset, b"wrong", record.value)
        self.assertEqual(self.apply(record), "quarantined")
        self.assertEqual(self.apply(record), "quarantined")
        self.assertFalse(inspect(self.run)["results"])
        self.assertEqual(len(inspect(self.run)["dead"]), 1)
        self.assertEqual(len(inspect(self.run)["attempts"]), 2)

    def test_group_isolation(self):
        self.assertEqual(self.apply(self.record(1)), "applied")
        self.assertEqual(self.apply(self.record(1), "fraud"), "applied")
        self.assertEqual({x["service"] for x in inspect(self.run)["results"]}, {"analytics", "fraud"})
