"""Inspection and controlled replay inside the application network."""
import base64
import hashlib
import json
import sys
import time
from urllib.request import Request, urlopen

from confluent_kafka import (
    Consumer, ConsumerGroupTopicPartitions, KafkaError, KafkaException, TopicPartition,
)

from a4.bus import BOOTSTRAP, SERVICES, TOPIC, Publisher, admin, group
from a4.model import canonical, key, validate
from a4.store import connect

QUERIES = {
    "results": """SELECT service,event_id,account_id,sequence_no,source_partition,source_offset,
                         applied_order,delta_minor,flagged FROM processed_events p
                  LEFT JOIN analytics_ledger a USING (service,event_id)
                  LEFT JOIN fraud_results f USING (service,event_id)
                  WHERE run_id=%s ORDER BY applied_order""",
    "totals": """SELECT account_id,net_minor::text,event_count FROM analytics_totals
                 WHERE account_id IN (SELECT account_id FROM processed_events WHERE run_id=%s)
                 ORDER BY account_id""",
    "dead": """SELECT service,failure_id,event_id,reason,retry_count,source_topic,
                       source_partition,source_offset,encode(key_bytes,'hex') AS key_hex,
                       encode(payload_bytes,'hex') AS payload_hex FROM dead_letters WHERE run_id=%s
                ORDER BY service,source_partition,source_offset""",
    "attempts": """SELECT attempt_id,service,instance,event_id,source_partition,source_offset,
                           outcome,retry_count,attempted_at FROM processing_attempts
                    WHERE run_id=%s ORDER BY attempt_id""",
}


def inspect(run):
    with connect() as conn, conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        return {label: conn.execute(sql, (run,)).fetchall() for label, sql in QUERIES.items()}


def members(client, group_id):
    try:
        desc = client.describe_consumer_groups([group_id], request_timeout=5)[group_id].result()
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.GROUP_ID_NOT_FOUND:
            raise
        return {"state": "DEAD", "members": []}
    return {
        "state": desc.state.name,
        "members": [{"id": m.member_id, "instance": m.client_id, "partitions": sorted(
            p.partition for p in m.assignment.topic_partitions if p.topic == TOPIC
        )} for m in desc.members],
    }


def state():
    for attempt in range(12):
        try:
            return describe_state()
        except KafkaException as exc:
            if exc.args[0].code() not in (
                KafkaError.NOT_COORDINATOR, KafkaError.COORDINATOR_NOT_AVAILABLE,
                KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
            ) or attempt == 11:
                raise
            time.sleep(0.5)
    raise AssertionError("unreachable")


def describe_state():
    client = admin()
    metadata = client.list_topics(TOPIC, timeout=5).topics[TOPIC]
    if metadata.error:
        raise RuntimeError(str(metadata.error))
    partitions = {p: {"leader": d.leader, "isr": d.isrs, "replicas": d.replicas}
                  for p, d in metadata.partitions.items()}
    groups = {}
    for service in SERVICES:
        gid = group(service)
        description = members(client, gid)
        if description["state"] == "DEAD":
            groups[service] = {"group": gid, **description, "offsets": {}}
            continue
        offsets = client.list_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(gid, [TopicPartition(TOPIC, p) for p in partitions])],
            request_timeout=5,
        )[gid].result().topic_partitions
        if any(p.error for p in offsets):
            raise RuntimeError("cannot inspect committed positions")
        groups[service] = {"group": gid, **description,
                           "offsets": {x.partition: x.offset for x in offsets}}
    return {"topic": TOPIC, "partitions": partitions, "groups": groups}


def reset(service, partition, offset):
    if service not in SERVICES or partition < 0 or offset < 0:
        raise ValueError("invalid scoped offset reset")
    client = admin()
    gid = group(service)
    description = members(client, gid)
    if description["members"] or description["state"] != "EMPTY":
        raise RuntimeError(f"refusing reset for group in state {description['state']}")
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"{gid}-reader",
                         "enable.auto.commit": False})
    try:
        low, high = consumer.get_watermark_offsets(TopicPartition(TOPIC, partition), timeout=5)
    finally:
        consumer.close()
    if not low <= offset < high:
        raise RuntimeError("target offset outside retained Kafka records")
    positions = client.list_consumer_group_offsets(
        [ConsumerGroupTopicPartitions(gid, [TopicPartition(TOPIC, partition)])], request_timeout=8,
    )[gid].result().topic_partitions
    if (len(positions) != 1 or positions[0].error or positions[0].partition != partition
            or positions[0].topic != TOPIC or not offset < positions[0].offset):
        raise RuntimeError("replay requires a known committed position strictly after target")
    result = client.alter_consumer_group_offsets(
        [ConsumerGroupTopicPartitions(gid, [TopicPartition(TOPIC, partition, offset)])],
        request_timeout=8,
    )[gid].result()
    if any(p.error for p in result.topic_partitions):
        raise RuntimeError("offset reset failed")
    return {"group": gid, "partition": partition, "next_offset": offset}


def read_records(receipts):
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "a4-audit-reader",
                         "enable.auto.commit": False, "enable.auto.offset.store": False,
                         "auto.offset.reset": "error", "fetch.wait.max.ms": 40})
    records = []
    try:
        for receipt in receipts:
            consumer.assign([TopicPartition(TOPIC, receipt["partition"], receipt["offset"])])
            deadline = time.monotonic() + 7
            while time.monotonic() < deadline:
                message = consumer.poll(0.5)
                if message is None:
                    continue
                if message.error() or message.offset() != receipt["offset"]:
                    raise RuntimeError("Kafka readback failed at requested offset")
                records.append({"partition": message.partition(), "offset": message.offset(),
                                "key_hex": (message.key() or b"").hex(),
                                "value_hex": (message.value() or b"").hex(),
                                "headers": [(k, (v or b"").hex()) for k, v in message.headers() or []]})
                break
            else:
                raise TimeoutError("Kafka readback timed out")
    finally:
        consumer.close()
    return records


def recover(service, failure_id, event):
    revised = validate(canonical(event))
    with connect() as conn:
        source = conn.execute(
            """SELECT event_id,run_id,reason FROM dead_letters WHERE service=%s AND failure_id=%s""",
            (service, failure_id),
        ).fetchone()
    if source is None:
        raise ValueError("DLQ reference was not found")
    if source["event_id"] and revised["event_id"] != source["event_id"]:
        raise ValueError("repair must retain original event_id")
    if source["run_id"] and revised["run_id"] != source["run_id"]:
        raise ValueError("repair must retain original run_id")
    if source["reason"] == "event_id payload conflict":
        raise ValueError("reconcile event_id conflicts before submitting a distinct event")
    digest = hashlib.sha256(canonical(revised)).hexdigest()
    with connect() as conn, conn.transaction():
        existing = conn.execute("SELECT payload_hash FROM event_identities WHERE event_id=%s",
                                (revised["event_id"],)).fetchone()
        if existing and existing["payload_hash"] != digest:
            raise ValueError("corrected event conflicts with an accepted event")
        conn.execute("""INSERT INTO repair_intents(failure_id,event_id,payload_hash)
                        VALUES (%s,%s,%s) ON CONFLICT (failure_id) DO NOTHING""",
                     (failure_id, revised["event_id"], digest))
        intent = conn.execute("SELECT payload_hash FROM repair_intents WHERE failure_id=%s",
                              (failure_id,)).fetchone()
        if intent["payload_hash"] != digest:
            raise ValueError("retry the original repair payload or reconcile manually")
    return Publisher().event(revised, headers=[("a4-recovery", f"{service}:{failure_id}".encode())])


def execute(action, args):
    if action == "state":
        return state()
    if action == "db":
        return inspect(args["run"])
    if action == "reset":
        return reset(**args)
    if action == "read":
        return read_records(args["receipts"])
    if action == "dlq":
        with connect() as conn:
            return conn.execute(
                """SELECT service,failure_id,event_id,run_id,reason,retry_count,source_topic,
                          source_partition,source_offset,encode(key_bytes,'hex') AS key_hex,
                          encode(payload_bytes,'hex') AS payload_hex,failed_at
                   FROM dead_letters WHERE (%(service)s::text IS NULL OR service=%(service)s)
                       AND (%(failure_id)s::text IS NULL OR failure_id=%(failure_id)s)
                   ORDER BY failed_at DESC LIMIT 25""",
                {"service": args.get("service"), "failure_id": args.get("failure_id")},
            ).fetchall()
    if action == "recover":
        return recover(**args)
    if action == "produce":
        publisher = Publisher()
        return [publisher.event(validate(canonical(x))) for x in args["events"]]
    if action == "inject":
        return Publisher().raw(base64.b64decode(args["key"]), base64.b64decode(args["value"]))
    if action == "http":
        with urlopen(Request(args["url"], data=canonical(args["event"]),
                             headers={"Content-Type": "application/json"}), timeout=12) as response:
            if response.status != 201:
                raise RuntimeError(f"unexpected producer HTTP status {response.status}")
            return json.load(response)
    raise ValueError(f"unknown tool action {action}")


if __name__ == "__main__":
    print(json.dumps(execute(sys.argv[1], json.load(sys.stdin)), default=str))
