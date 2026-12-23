#!/usr/bin/env bash
# Alternate dependency source for the native test suite. Linux x86_64, Java 21.
set -euo pipefail
cd "$(dirname "$0")/.."
rt=$(realpath -m "${1:?new private runtime directory}")
mkdir -m 700 "$rt"
curl --fail --location --retry 2 https://archive.apache.org/dist/kafka/4.1.1/kafka_2.13-4.1.1.tgz -o "$rt/kafka.tgz"
curl --fail --location --retry 2 https://repo.maven.apache.org/maven2/io/zonky/test/postgres/embedded-postgres-binaries-linux-amd64/16.11.0/embedded-postgres-binaries-linux-amd64-16.11.0.jar -o "$rt/pg.jar"
(
 cd "$rt"
 sha256sum -c - <<'HASH'
791e8ee6996982d8055829367a80391f94c1bca7329b2fbb658bfc211a77472e  kafka.tgz
7f78235db9c0d94e933e81ec43d00708a5533841d7eb3a9b6b86bb1fd465ae2f  pg.jar
HASH
 tar xzf kafka.tgz kafka_2.13-4.1.1/libs
 ln -s kafka_2.13-4.1.1/libs jars
 unzip -p pg.jar postgres-linux-x86_64.txz | tar xJ
)
LD_LIBRARY_PATH="$rt/lib" "$rt/bin/initdb" -A trust --no-locale -E UTF8 -D "$rt/pgdata"
cat > "$rt/native.properties" <<PROPS
process.roles=broker,controller
node.id=0
controller.quorum.voters=0@127.0.0.1:19093
listeners=PLAINTEXT://127.0.0.1:19092,CONTROLLER://127.0.0.1:19093
advertised.listeners=PLAINTEXT://127.0.0.1:19092
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$rt/kafka-data
auto.create.topics.enable=false
offsets.topic.replication.factor=1
offsets.topic.num.partitions=6
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
min.insync.replicas=1
group.initial.rebalance.delay.ms=500
unclean.leader.election.enable=false
PROPS
java -cp "$rt/jars/*" kafka.tools.StorageTool format -t MkU3OEVBNTcwNTJENDM2Qk -c "$rt/native.properties"
