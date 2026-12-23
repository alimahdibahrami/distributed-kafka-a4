import os
import socket
import time

from confluent_kafka import Consumer, KafkaException
import psycopg

from a4.bus import BOOTSTRAP, TOPIC, group
from a4.model import Record, log
from a4.store import connect, identify, process

INSTANCE = socket.gethostname()


def persist(record, service, instance, operation=None):
    operation = operation or process
    for attempt in range(3):
        try:
            with connect() as conn:
                return operation(conn, record, service, instance, attempt), attempt
        except (psycopg.OperationalError, psycopg.errors.SerializationFailure,
                psycopg.errors.DeadlockDetected, psycopg.errors.LockNotAvailable,
                psycopg.errors.QueryCanceled) as exc:
            log("db_retry", group=group(service), instance=instance, partition=record.partition,
                offset=record.offset, retry_count=attempt, error=type(exc).__name__)
            if attempt == 2:
                raise
            time.sleep(0.2 * 2**attempt)
    raise AssertionError("unreachable")


def run(service, halt, health):
    instance = os.getenv("A4_INSTANCE", INSTANCE)
    delay = float(os.getenv("A4_PROCESS_DELAY", "0"))
    member = Consumer({
        "bootstrap.servers": BOOTSTRAP, "group.id": group(service), "client.id": instance,
        "enable.auto.commit": False, "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest", "partition.assignment.strategy": "range",
        "session.timeout.ms": 6000, "heartbeat.interval.ms": 1000,
        "max.poll.interval.ms": 120000, "socket.timeout.ms": 10000,
    })

    def assignment(action, partitions):
        log(action, group=group(service), instance=instance,
            partitions=[p.partition for p in partitions])

    member.subscribe([TOPIC], on_assign=lambda _, p: assignment("assigned", p),
                     on_revoke=lambda _, p: assignment("revoked", p),
                     on_lost=lambda _, p: assignment("lost", p))
    try:
        while not halt.is_set():
            health["tick"] = time.monotonic()
            message = member.poll(0.5)
            if message is None:
                continue
            if message.error():
                log("kafka_poll_error", group=group(service), error=message.error().name())
                if message.error().fatal():
                    raise KafkaException(message.error())
                continue
            record = Record(message.topic(), message.partition(), message.offset(),
                            message.key(), message.value())
            if delay:
                time.sleep(delay)
            outcome, retries = persist(record, service, instance)
            event_id, _ = identify(record.value)
            log(outcome, group=group(service), instance=instance, event_id=event_id,
                partition=record.partition, offset=record.offset, retry_count=retries)
            # Available only in the explicit native fault-injection test profile.
            if (os.getenv("A4_TEST_MODE") == "1" and event_id
                    and event_id == os.getenv("A4_TEST_CRASH_EVENT")):
                os._exit(86)
            committed = member.commit(message=message, asynchronous=False)
            if not committed or any(p.error for p in committed):
                raise RuntimeError("offset commit unconfirmed")
            log("committed", group=group(service), instance=instance,
                partition=record.partition, next_offset=record.offset + 1)
    finally:
        member.close()
