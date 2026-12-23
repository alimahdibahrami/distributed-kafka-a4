# Bonus — Kafka replication and one-broker failure

This profile uses a separate namespace, three combined KRaft Controller/Broker nodes with separate claims, RF=3, min ISR=2 and producer acks=all. It is sized for an isolated cluster with roughly 6 GiB free for Minikube. Stop the core Minikube profile after validating it if RAM is tight.

```bash
export A4_PROFILE=a4-kafka-bonus
export A4_NAMESPACE=a4-kafka-bonus
export A4_BONUS=1
export A4_MEMORY_MB=6144
bash scripts/ops.sh cluster
bash scripts/ops.sh build
bash scripts/ops.sh load
bash scripts/ops.sh deploy
mkdir -p runs
python3 bonus/run.py "runs/bonus-$(date +%s)"
```

The script streams actual producer inputs, scales the bonus Kafka StatefulSet down to two (removing broker 2), verifies eight or more acknowledgements observed during two-replica ISR and reads those inputs back while broker 2 is down. It restores scale and verifies three-way ISR plus all ACK coordinates again. Unknown delivery is recorded separately. The base profile is untouched. One host housing three brokers is a broker-process fault demonstration.

To repeat on native JVM Kafka:

```bash
PYTHONPATH=source python bonus/run.py runs/bonus-native --native-runtime /tmp/a4-runtime
```

Native evidence is not cluster evidence. Broker log directories from the native test remain in the scratch run directory. The handoff includes text/JSON evidence and excludes internal broker logs and offsets on disk.
