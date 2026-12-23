# Kafka financial event processing

Distributed Systems · Assignment 4 · IUST

An HTTP producer publishes account-keyed transactions. Two Kafka consumer groups independently compute account analytics and fraud results in PostgreSQL. [Architecture and delivery semantics](docs/ARCHITECTURE.md).

## Release

- Application tag `docker.io/alimahdibahrami/a4-finance:1.0.1-r1`
- Immutable Linux amd64 image `docker.io/alimahdibahrami/a4-finance@sha256:104b6d8d3358cec259d84d4a8d4113bf34a418ca9025b33d2c013e36dacd9d3a`
- Infrastructure uses Apache Kafka 4.1.1 and PostgreSQL 16.11 on Minikube.
- See [deployment metadata](deployment/release.json) and the [pinned manifests](deployment/). All three deployments and both bootstrap jobs use the same application image.
- The original live runs used a locally loaded image. The Docker Hub digest was subsequently verified on the three application deployments in the Bonus profile.

## Running

Use an isolated Minikube cluster and a matching kubeconfig context. The deployment script creates the database secret, initializes the schema and topic, then starts the applications. For a private registry preload the pinned image on the node or configure image pull credentials on the namespace's default service account first. Never commit credentials. If precreating a namespace, label it a4-owner=kafka-finance.

```bash
export A4_PROFILE=a4-kafka-r1 A4_NAMESPACE=a4-finance-r1 A4_BONUS=0
source deployment/environment.sh
bash scripts/ops.sh deploy
bash scripts/ops.sh status
bash scripts/ops.sh smoke
```

On a dedicated test deployment, run `bash scripts/live_suite.sh` to exercise parallel processing, consumer Pod failure, duplicate handling, per-account ordering, DLQ recovery, replay and Kafka Pod recreation. These tests deliberately disrupt test workloads. See [experiment scripts](experiments/).

Use a separate three-broker profile for the bonus.

```bash
export A4_PROFILE=a4-kafka-bonus A4_NAMESPACE=a4-kafka-bonus A4_BONUS=1
source deployment/environment.sh
bash scripts/ops.sh deploy
python3 bonus/run.py "runs/bonus-$(date +%s)"
```

## Verification

With Python 3.12 and requirements installed, run `PYTHONPATH=source python3 -m unittest discover -s tests`. Database tests require an isolated test configuration. Native JSON fixtures are kept under experiments for regression tests. [Selected live evidence](evidence/live/) is separate.

- Core ran 144 assertions across six experiments. After Kafka Pod recreation all 130 experiment records and nine durability records were readable. The three application readiness endpoints subsequently returned OK.
- Bonus used RF 3, min ISR 2 and acks=all. ISR changed from 3 to 2 and back to 3. All 21 ACKs were verified, including eight during degraded operation. Each consumer processed 21 records. Partition 1 changed leader but received none of the 21 records. The test stopped one broker on a single Minikube node.

Build with `docker build -f docker/Dockerfile -t a4-finance:1.0.1-r1 .` or use the offline Dockerfile with BuildKit and a wheels build context containing the pinned dependencies.

## Release history

The repository imports a reviewed snapshot in topical commits. Commit timestamps reflect publication work. The original test run identifiers and UTC timestamps are preserved in [the core experiment summary](evidence/live/core/experiments-summary.json) and [the broker test](evidence/live/bonus/result.json).
