SELECT pg_advisory_xact_lock(442026);
CREATE TABLE IF NOT EXISTS processed_events (
    service text NOT NULL CHECK (service IN ('analytics', 'fraud')),
    event_id text NOT NULL,
    payload_hash text NOT NULL,
    transaction_id text NOT NULL,
    run_id text NOT NULL,
    account_id text NOT NULL,
    sequence_no integer NOT NULL,
    source_topic text NOT NULL,
    source_partition integer NOT NULL,
    source_offset bigint NOT NULL,
    applied_order bigint GENERATED ALWAYS AS IDENTITY,
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (service, event_id)
);
CREATE INDEX IF NOT EXISTS processed_run ON processed_events (run_id, service, account_id);
CREATE TABLE IF NOT EXISTS analytics_ledger (
    service text GENERATED ALWAYS AS ('analytics') STORED,
    event_id text PRIMARY KEY,
    delta_minor bigint NOT NULL,
    FOREIGN KEY (service, event_id) REFERENCES processed_events(service, event_id)
);
CREATE TABLE IF NOT EXISTS analytics_totals (
    account_id text PRIMARY KEY,
    net_minor numeric NOT NULL,
    event_count bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS fraud_results (
    service text GENERATED ALWAYS AS ('fraud') STORED,
    event_id text PRIMARY KEY,
    flagged boolean NOT NULL,
    FOREIGN KEY (service, event_id) REFERENCES processed_events(service, event_id)
);
CREATE TABLE IF NOT EXISTS dead_letters (
    service text NOT NULL,
    failure_id text NOT NULL,
    event_id text,
    run_id text,
    source_topic text NOT NULL,
    source_partition integer NOT NULL,
    source_offset bigint NOT NULL,
    key_bytes bytea,
    payload_bytes bytea,
    reason text NOT NULL,
    retry_count integer NOT NULL,
    failed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (service, failure_id)
);
CREATE TABLE IF NOT EXISTS processing_attempts (
    attempt_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    service text NOT NULL,
    instance text NOT NULL,
    event_id text,
    run_id text,
    source_topic text NOT NULL,
    source_partition integer NOT NULL,
    source_offset bigint NOT NULL,
    outcome text NOT NULL CHECK (outcome IN ('applied', 'duplicate', 'quarantined')),
    retry_count integer NOT NULL,
    attempted_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS attempts_run ON processing_attempts(run_id, service, attempt_id);

-- Groups can receive conflicting copies on different partitions in opposite order.
-- A single committed payload wins globally. Each group still applies its own effect.
CREATE TABLE IF NOT EXISTS event_identities (
    event_id text PRIMARY KEY,
    payload_hash text NOT NULL
);
LOCK TABLE processed_events IN SHARE ROW EXCLUSIVE MODE;
INSERT INTO event_identities (event_id,payload_hash)
SELECT DISTINCT event_id,payload_hash FROM processed_events
ON CONFLICT (event_id) DO NOTHING;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM processed_events p JOIN event_identities i USING(event_id)
               WHERE p.payload_hash <> i.payload_hash) THEN
        RAISE EXCEPTION 'Conflicting historical event identities. Reconcile before upgrade.';
    END IF;
END $$;

-- A repair may be published twice after an uncertain ACK. Bind retries across services.
CREATE TABLE IF NOT EXISTS repair_intents (
    failure_id text PRIMARY KEY,
    event_id text NOT NULL,
    payload_hash text NOT NULL
);
