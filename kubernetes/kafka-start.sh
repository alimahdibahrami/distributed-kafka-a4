#!/bin/bash
set -euo pipefail
node="${HOSTNAME##*-}"
voters=""
for ((i=0; i<KAFKA_CLUSTER_SIZE; i++)); do
  voters+="${voters:+,}${i}@kafka-${i}.kafka-peer:9093"
done
cat > /tmp/a4-kafka.properties <<PROPS
process.roles=broker,controller
node.id=$node
controller.quorum.voters=$voters
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
advertised.listeners=PLAINTEXT://${HOSTNAME}.kafka-peer:9092
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=/var/lib/kafka/data/logs
auto.create.topics.enable=false
offsets.topic.replication.factor=$KAFKA_CLUSTER_SIZE
offsets.topic.num.partitions=6
transaction.state.log.replication.factor=$KAFKA_CLUSTER_SIZE
transaction.state.log.min.isr=$A4_MIN_ISR
min.insync.replicas=$A4_MIN_ISR
group.initial.rebalance.delay.ms=500
unclean.leader.election.enable=false
PROPS
/opt/kafka/bin/kafka-storage.sh format --ignore-formatted -t MkU3OEVBNTcwNTJENDM2Qk -c /tmp/a4-kafka.properties
exec /opt/kafka/bin/kafka-server-start.sh /tmp/a4-kafka.properties
