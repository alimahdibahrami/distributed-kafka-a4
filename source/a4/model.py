import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime

ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,95}")
FIELDS = {"schema_version", "event_id", "transaction_id", "account_id", "event_type",
          "amount_minor", "currency", "occurred_at", "sequence_no", "run_id"}


class Invalid(ValueError):
    pass


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise Invalid("duplicate JSON field")
    return result


def validate(raw):
    if raw is None or len(raw) > 16384:
        raise Invalid("empty or oversized event")
    try:
        event = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_object)
    except Invalid:
        raise
    except (ValueError, RecursionError) as exc:
        raise Invalid("invalid UTF-8 JSON") from exc
    if not isinstance(event, dict) or event.keys() != FIELDS:
        raise Invalid("unexpected event fields")
    for name in ("event_id", "transaction_id", "account_id", "run_id"):
        if not isinstance(event[name], str) or not ID.fullmatch(event[name]):
            raise Invalid(f"invalid {name}")
    for name, minimum, maximum in (
        ("schema_version", 1, 1), ("amount_minor", 1, 10**12), ("sequence_no", 1, 2**31 - 1)
    ):
        if type(event[name]) is not int or not minimum <= event[name] <= maximum:
            raise Invalid(f"invalid {name}")
    if event["event_type"] not in ("deposit", "withdrawal") or event["currency"] != "IRR":
        raise Invalid("unsupported event type or currency")
    try:
        value = event["occurred_at"]
        if not isinstance(value, str) or not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?Z", value
        ):
            raise ValueError
        datetime.fromisoformat(value)
    except ValueError as exc:
        raise Invalid("occurred_at must be a UTC timestamp") from exc
    return event


def key(event):
    return event["account_id"].encode("ascii")


def effects(event):
    withdrawal = event["event_type"] == "withdrawal"
    amount = event["amount_minor"]
    return -amount if withdrawal else amount, withdrawal and amount >= 500_000


@dataclass(frozen=True)
class Record:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None

    @property
    def failure_id(self):
        return hashlib.sha256(canonical([self.topic, self.partition, self.offset])).hexdigest()


def fixture(run, number, account="one", sequence=None):
    return {
        "schema_version": 1, "event_id": f"{run}-{number}", "transaction_id": f"tx-{run}-{number}",
        "account_id": f"{run}-{account}", "event_type": "withdrawal" if number % 2 else "deposit",
        "amount_minor": 500_000 + number, "currency": "IRR",
        "occurred_at": "2026-12-10T00:00:00Z", "sequence_no": sequence or number,
        "run_id": run,
    }


def log(action, **fields):
    from datetime import timezone
    print(json.dumps({"utc": datetime.now(timezone.utc).isoformat(), "action": action, **fields},
                     default=str), flush=True)
