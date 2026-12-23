# معماری و قرارداد پردازش

```mermaid
flowchart TD
    Client["Event source / demo client"] --> Producer["Producer Deployment"]
    Producer --> Kafka[("Kafka transactions / 3 partitions")]
    Kafka --> A["Analytics / a4-analytics"]
    Kafka --> F["Fraud / a4-fraud"]
    A --> DB[("PostgreSQL / ledger and totals")]
    F --> DB
    A --> DLQ[("PostgreSQL / dead_letters")]
    F --> DLQ
    DLQ --> R["Controlled repair"]
    R --> Producer
```

Database stores analytical projections. The producer accepts synthetic transaction events from an external source. Any authoritative ledger and its transaction validation belong to that external source. If a bank needs atomic source-to-Kafka publication, integrate an outbox at the authoritative source.

## Event v1

| Field | Type and constraint |
|---|---|
| schema_version | integer 1 |
| event_id, transaction_id, account_id, run_id | ASCII identifiers, 1–96 chars, initial alphanumeric and alphabet `[A-Za-z0-9._-]` |
| event_type | `deposit` or `withdrawal` |
| amount_minor | positive integer, up to 10¹² |
| currency | `IRR` |
| occurred_at | RFC 3339 UTC timestamp ending in Z, fractional seconds optional |
| sequence_no | integer 1–2³¹−1, a fixture or upstream ordering marker |

Producer endpoint `POST /events` accepts the exact JSON object with no repeated fields, body at most 16 KiB. It returns 201 and Kafka coordinates after an ACK. A 503 may represent an unknown delivery and a caller may safely resubmit the same payload and event_id. The HTTP API is deployed only within the lab cluster. UTF-8 account bytes and the Java-compatible Murmur2 partitioner key every record. Repartitioning, overlapping writers and repairs can change business sequence. The guarantee covers actual Kafka offset order for a fixed key and fixed partition count, with per-partition serial processing.

## Durability and offset policy

- Core topic `financial.transactions.v1` has three partitions, RF=1, min ISR=1, seven-day retention, and unclean leader election disabled. KRaft storage contains logs, consumer offsets and metadata on the claim. Producer uses `acks=all`, idempotent requests and bounded delivery timeout.
- In each service, a primary key on `(service,event_id)` and canonical SHA-256 identify identical deliveries and ID conflicts. Insert, ledger/aggregate or fraud effect, and attempt audit are committed together under PostgreSQL's default READ COMMITTED. Upsert serializes concurrent aggregate increments. Consumers finish one record at a time and commit its next Kafka offset synchronously.
- A crash after DB commit and before Kafka commit causes replay with a duplicate audit entry. A commit failure terminates the worker. A replacement resumes from the durable group position. The model assumes retained Kafka input and durable PostgreSQL. No distributed transaction atomically joins Kafka and PostgreSQL.
- At RF=1, a broker process restart with intact storage is the supported durability test. Node/disk loss, abrupt power loss before flush, and expiration are outside that test. The app deployment intentionally has no external Kafka listener.
- Account series use the DB identity `applied_order` for accepted records within a partition. Gaps in the identity are expected. Later offsets follow quarantined messages. A repaired record is a new append and receives a new coordinate, even when its input business sequence is older.

## Retry and recoverable dead letters

Permanent payload errors or key mismatch are parked immediately. Event ID/payload conflicts go to the same quarantine with a distinct reason. PostgreSQL table `dead_letters` is the durable DLQ equivalent. It records raw bytes, key, source coordinates, fallback fingerprint, service, error and retry count, with unique `(service,failure_id)`. Isolation record and attempt audit commit before the Kafka offset. Three transient DB attempts with 0.2/0.4 s backoff precede process exit. During a total DB outage, processing waits for restart from the unchanged offset because neither output nor quarantine can be committed.

Read the queue using `a4.toolkit dlq` even for malformed payloads lacking event_id or run_id. Inspect and submit a corrected payload with `a4.toolkit recover`. Recovery preserves any original IDs and adds Kafka header `a4-recovery` with the originating service/failure_id. The original record remains inspectable and no automatic requeue loop exists. Conflicting event IDs require human reconciliation. Retain the same corrected payload across retry.

## Observability

Application lines record UTC, group, instance, source partition/offset, outcome, retries and next committed offset. Workload liveness observes worker loop progress, readiness checks Kafka leadership and DB schema where relevant. Kafka metadata/group state and durable PostgreSQL audit are captured together for experiments. `commands.jsonl` contains synthetic input, exact queries are in `source/a4/toolkit.py`, and outcomes can be recomputed offline with the verifier.

## Version choices

| Component | Version |
|---|---|
| Kafka and Kafka Docker image | 4.1.1 in KRaft mode |
| PostgreSQL and PostgreSQL Docker image | 16.11 |
| Container Python | 3.12.12, Debian Bookworm slim |
| Clients | confluent-kafka 2.12.2, psycopg 3.2.13 |
| Static Kubernetes render | kubectl 1.33.6, Kustomize 5.6.0 |
| Native test JVM | OpenJDK 21 |

References [Kafka 4.1 documentation](https://kafka.apache.org/41/documentation/), [Confluent Python client](https://docs.confluent.io/kafka-clients/python/current/index.html), and the official assignment bundled under `reference/`.

## Reviewed revision R1

The first committed canonical payload in event_identities wins across services, even when two incompatible records arrive in opposite orders on different partitions. The service-specific key still controls each projection. The claim and the effect share the transaction. Existing rows are backfilled during migration. Historical disagreements stop migration for manual reconciliation. Quiesce legacy writers before upgrading.

A repair_intents row fixes one canonical correction per failed coordinate across both groups before publishing. Retrying an identical correction is safe after an unknown ACK. An operator must resolve any changed correction. A repair is an append. The controlled reset tool requires a stopped group and a retained target below the current committed position. Keep the group stopped until the reset has been read back.
