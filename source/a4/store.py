import hashlib
import json
import os
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

from a4.model import ID, Invalid, canonical, effects, key, validate


def connect():
    return psycopg.connect(
        os.getenv("A4_DATABASE_URL", ""),
        connect_timeout=3,
        options="-c statement_timeout=5000 -c lock_timeout=3000",
        autocommit=True,
        row_factory=dict_row,
    )


def migrate():
    migration = Path(os.getenv("A4_MIGRATION", "database/001_init.sql"))
    with connect() as conn, conn.transaction():
        conn.execute(migration.read_text())


def identify(raw):
    try:
        value = json.loads(raw or b"null")
        if isinstance(value, dict):
            return tuple(v if isinstance(v := value.get(k), str) and ID.fullmatch(v)
                         else None for k in ("event_id", "run_id"))
    except (ValueError, RecursionError):
        pass
    return None, None


def quarantine(conn, record, service, identity, reason, retries):
    conn.execute(
        """INSERT INTO dead_letters (service,failure_id,event_id,run_id,source_topic,source_partition,source_offset,key_bytes,payload_bytes,reason,retry_count) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT (service, failure_id) DO NOTHING""",
        (service, record.failure_id, *identity, record.topic, record.partition, record.offset,
         record.key, record.value, reason, retries),
    )
    return "quarantined"


def apply_effect(conn, record, service, event, retries):
    digest = hashlib.sha256(canonical(event)).hexdigest()
    claimed = conn.execute(
        """INSERT INTO event_identities(event_id,payload_hash) VALUES (%s,%s)
           ON CONFLICT (event_id) DO NOTHING RETURNING event_id""",
        (event["event_id"], digest),
    ).fetchone()
    if not claimed:
        winner = conn.execute("SELECT payload_hash FROM event_identities WHERE event_id=%s",
                              (event["event_id"],)).fetchone()
        if winner["payload_hash"] != digest:
            return quarantine(conn, record, service, (event["event_id"], event["run_id"]),
                              "event_id payload conflict", retries)
    inserted = conn.execute(
        """INSERT INTO processed_events
               (service,event_id,payload_hash,transaction_id,run_id,account_id,sequence_no,
                source_topic,source_partition,source_offset)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
           ON CONFLICT (service,event_id) DO NOTHING RETURNING event_id""",
        (service, event["event_id"], digest, event["transaction_id"], event["run_id"],
         event["account_id"], event["sequence_no"], record.topic, record.partition, record.offset),
    ).fetchone()
    if inserted is None:
        prior = conn.execute(
            "SELECT payload_hash FROM processed_events WHERE service=%s AND event_id=%s",
            (service, event["event_id"]),
        ).fetchone()
        if prior["payload_hash"] == digest:
            return "duplicate"
        return quarantine(conn, record, service, (event["event_id"], event["run_id"]),
                          "event_id payload conflict", retries)
    delta, flagged = effects(event)
    if service == "analytics":
        conn.execute("INSERT INTO analytics_ledger(event_id,delta_minor) VALUES (%s,%s)",
                     (event["event_id"], delta))
        conn.execute(
            """INSERT INTO analytics_totals VALUES (%s,%s,1) ON CONFLICT (account_id)
               DO UPDATE SET net_minor=analytics_totals.net_minor + EXCLUDED.net_minor,
                             event_count=analytics_totals.event_count + 1""",
            (event["account_id"], delta),
        )
    else:
        conn.execute("INSERT INTO fraud_results(event_id,flagged) VALUES (%s,%s)",
                     (event["event_id"], flagged))
    return "applied"


def process(conn, record, service, instance, retries=0):
    identity = identify(record.value)
    with conn.transaction():
        try:
            event = validate(record.value)
            if record.key != key(event):
                raise Invalid("Kafka key does not match account_id")
        except Invalid as exc:
            outcome = quarantine(conn, record, service, identity, str(exc), retries)
        else:
            outcome = apply_effect(conn, record, service, event, retries)
        conn.execute(
            """INSERT INTO processing_attempts
               (service,instance,event_id,run_id,source_topic,source_partition,source_offset,
                outcome,retry_count)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            (service, instance, *identity, record.topic, record.partition, record.offset,
             outcome, retries),
        )
    return outcome
