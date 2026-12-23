"""Real PostgreSQL regressions for shared identities, DLQ and transaction failures."""
import os
import unittest
from unittest.mock import patch
from uuid import uuid4

from a4.model import Record, canonical, fixture, key
from a4.store import connect, process, migrate
from a4.toolkit import inspect, recover


@unittest.skipUnless(os.getenv("A4_DB_INTEGRATION") == "1", "isolated PostgreSQL only")
class ReviewStoreTests(unittest.TestCase):
    def setUp(self):
        self.rid = f"review-{uuid4().hex[:12]}"

    def test_conflict_across_different_account_partitions(self):
        first = fixture(self.rid, 1)
        other = dict(first, account_id=self.rid + "-other", amount_minor=6)
        a, b = [Record(self.rid, p, 0, key(e), canonical(e)) for p, e in enumerate([first, other])]
        with connect() as db:
            outcomes = [process(db, rec, role, "review") for role, rec in (
                ("analytics", a), ("fraud", b), ("analytics", b), ("fraud", a))]
        state = inspect(self.rid)
        self.assertEqual(outcomes, ["applied", "quarantined", "quarantined", "applied"])
        self.assertEqual({x["account_id"] for x in state["results"]}, {first["account_id"]})
        self.assertEqual(len(state["dead"]), 2)

    @patch("a4.toolkit.Publisher")
    def test_repair_with_no_original_id_cannot_fork_on_retry(self, publisher):
        raw = Record(self.rid, 0, 0, None, b"not-json")
        with connect() as db:
            for role in ("analytics", "fraud"):
                self.assertEqual(process(db, raw, role, "review"), "quarantined")
        repaired = fixture(self.rid, 1)
        recover("analytics", raw.failure_id, repaired)
        recover("fraud", raw.failure_id, repaired)
        with self.assertRaises(ValueError):
            recover("fraud", raw.failure_id, fixture(self.rid, 2))
        self.assertEqual(publisher.return_value.event.call_count, 2)

    def test_migration_twice_and_failed_quarantine_rollback(self):
        migrate()
        migrate()
        e = fixture(self.rid, 1)
        rec = Record(self.rid, 0, 1, None, canonical(e))
        with connect() as db:
            with self.assertRaises(RuntimeError), patch("a4.store.quarantine", side_effect=RuntimeError):
                process(db, rec, "analytics", "review")
            self.assertFalse(any(inspect(self.rid).values()))
            self.assertEqual(process(db, rec, "analytics", "review"), "quarantined")
