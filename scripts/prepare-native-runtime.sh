#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
rt=$(realpath -m "${1:?provide a fresh runtime directory}")
mkdir "$rt"
curl -fsSL https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/3.9.11/apache-maven-3.9.11-bin.tar.gz | tar xz -C "$rt"
opts=()
if [[ -n ${A4_MAVEN_SETTINGS:-} ]]; then opts=(-s "$A4_MAVEN_SETTINGS"); fi
"$rt/apache-maven-3.9.11/bin/mvn" -B "${opts[@]}" -f scripts/native-runtime-pom.xml \
  org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies "-DoutputDirectory=$rt/jars"
unzip -p "$rt/jars/embedded-postgres-binaries-linux-amd64-16.11.0.jar" postgres-linux-x86_64.txz | tar xJ -C "$rt"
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
