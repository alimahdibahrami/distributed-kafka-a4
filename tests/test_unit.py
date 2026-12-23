import json
import unittest
from unittest.mock import MagicMock, patch

from a4 import model
from a4.consumer import persist
import psycopg


class ModelTests(unittest.TestCase):
    def setUp(self):
        self.event = model.fixture("unit", 1)

    def test_round_trip_and_key(self):
        self.assertEqual(model.validate(model.canonical(self.event)), self.event)
        self.assertEqual(model.key(self.event), b"unit-one")

    def test_integer_boundaries(self):
        for value in (False, True, 0, -1, 3.0, "100", 10**12 + 1):
            with self.subTest(value=value), self.assertRaises(model.Invalid):
                model.validate(model.canonical({**self.event, "amount_minor": value}))

    def test_valid_extreme_amount(self):
        self.assertEqual(model.validate(model.canonical({**self.event, "amount_minor": 10**12}))
                         ["amount_minor"], 10**12)

    def test_bad_envelopes(self):
        for raw in (b"", b"null", b"[]", b"\xff", b"{" * 17000,
                    b'{"amount_minor":' + b'9' * 5000 + b'}', None):
            with self.subTest(raw_type=type(raw)), self.assertRaises(model.Invalid):
                model.validate(raw)

    def test_duplicate_json_fields(self):
        values = json.dumps(self.event)
        with self.assertRaises(model.Invalid):
            model.validate((values[:-1] + ',"amount_minor":123}').encode())

    def test_version_type(self):
        with self.assertRaises(model.Invalid):
            model.validate(model.canonical({**self.event, "schema_version": True}))

    def test_bad_date_and_identifier(self):
        for field, value in (("occurred_at", "2026-02-30T00:00:00Z"),
                             ("occurred_at", "2026-12-10"),
                             ("account_id", " spaced"), ("event_id", "A" * 97),
                             ("currency", "USD"), ("event_type", ["deposit"])):
            with self.subTest(field=field), self.assertRaises(model.Invalid):
                model.validate(model.canonical({**self.event, field: value}))

    def test_effects(self):
        self.assertEqual(model.effects(self.event), (-500001, True))
        self.assertEqual(model.effects({**self.event, "amount_minor": 499999}), (-499999, False))
        self.assertEqual(model.effects({**self.event, "event_type": "deposit"}), (500001, False))

    def test_quarantine_identity_stable_for_coordinate(self):
        first = model.Record("t", 0, 1, b"k", b"value")
        same = model.Record("t", 0, 1, None, None)
        other = model.Record("t", 1, 1, b"k", b"value")
        self.assertEqual(first.failure_id, same.failure_id)
        self.assertNotEqual(first.failure_id, other.failure_id)


class RetryTests(unittest.TestCase):
    @patch("a4.consumer.time.sleep")
    @patch("a4.consumer.connect")
    def test_retry_once_then_success(self, connect, sleep):
        operation = MagicMock(side_effect=[psycopg.OperationalError(), "applied"])
        self.assertEqual(persist(model.Record("t", 0, 1, None, None), "analytics",
                                 "test", operation), ("applied", 1))
        self.assertEqual(connect.call_count, 2)
        sleep.assert_called_once_with(0.2)

    @patch("a4.consumer.time.sleep")
    @patch("a4.consumer.connect")
    def test_retry_exhausted(self, connect, sleep):
        connect.side_effect = psycopg.OperationalError()
        with self.assertRaises(psycopg.OperationalError):
            persist(model.Record("t", 0, 1, None, None), "analytics", "test")
        self.assertEqual(connect.call_count, 3)
        self.assertEqual(sleep.call_count, 2)

    @patch("a4.consumer.connect")
    def test_unexpected_error_not_retried(self, connect):
        with self.assertRaises(psycopg.IntegrityError):
            persist(model.Record("t", 0, 1, None, None), "analytics", "test",
                    MagicMock(side_effect=psycopg.IntegrityError()))
        self.assertEqual(connect.call_count, 1)
