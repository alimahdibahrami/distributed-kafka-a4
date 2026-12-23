#!/usr/bin/env bash
set -euo pipefail
: "${A4_NATIVE_RUNTIME:?Set path to native Kafka jars and PostgreSQL binaries}"
: "${A4_NATIVE_RESULTS:?Set a fresh evidence directory path}"
cd "$(dirname "$0")/.."
rt=$(realpath "$A4_NATIVE_RUNTIME")
out=$(realpath -m "$A4_NATIVE_RESULTS")
mkdir "$out"
export PYTHONPATH="$PWD/source${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONDONTWRITEBYTECODE=1 LD_LIBRARY_PATH="$rt/lib"
export A4_BOOTSTRAP=127.0.0.1:19092
export A4_DATABASE_URL="postgresql://$(id -un)@127.0.0.1:15432/postgres"
export A4_HTTP_PORT=18097
export NO_PROXY="127.0.0.1,localhost${NO_PROXY:+,$NO_PROXY}"
export no_proxy="$NO_PROXY"
python - <<'CHECK_PORTS'
import socket
for port in (15432, 18097, 19092, 19093):
    with socket.socket() as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", port))
CHECK_PORTS
export A4_GROUP_PREFIX="a4-native-$(date +%s)"
# Runtime directories and port numbers are reserved for this isolated suite.
java -Xmx384m -cp "$rt/jars/*" kafka.Kafka "$rt/native.properties" > "$out/kafka.log" 2>&1 &
broker=$!
"$rt/bin/postgres" -D "$rt/pgdata" -h 127.0.0.1 -p 15432 -c unix_socket_directories= > "$out/postgres.log" 2>&1 &
pg=$!
producer=
trap 'kill ${producer:+"$producer"} "$broker" "$pg" 2>/dev/null || true; wait || true' EXIT
for _ in {1..35}; do
  if python -c 'import socket; [socket.create_connection(("127.0.0.1", p), .5).close() for p in (19092,15432)]' 2>/dev/null; then break; fi
  sleep 1
done
kill -0 "$broker" "$pg"
python -m a4.service migrate
python -m a4.service init-topic
python -m a4.service producer > "$out/producer.log" 2>&1 &
producer=$!
rc=0
A4_DB_INTEGRATION=1 python -m unittest discover -s tests -p 'test*db.py' -v > "$out/db-unit.log" 2>&1 || rc=1
if [[ $# == 0 ]]; then set -- E01 E02 E03 E04 E05 E06; fi
for id in "$@"; do
  python scripts/experiment.py run "$id" "$out/$id" --native || rc=1
  if [[ -f "$out/$id/observations.json" ]]; then
    python scripts/experiment.py verify "$id" "$out/$id" > "$out/$id-verifier.json" || rc=1
  fi
done
python scripts/native_faults.py "$out/failure" > "$out/failure.log" 2>&1 || rc=1
if [[ "$rc" == 0 ]]; then
  kill -TERM "$broker"
  wait "$broker" || :
  java -Xmx384m -cp "$rt/jars/*" kafka.Kafka "$rt/native.properties" > "$out/kafka-restart.log" 2>&1 &
  broker=$!
  for _ in {1..20}; do
    if printf '{}' | python -m a4.toolkit state > "$out/restart-state.json" 2> "$out/restart-retry.log"; then break; fi
    sleep 1
  done
  python scripts/native_durability.py "$out" > "$out/durability.json" 2> "$out/durability-error.log" || rc=1
fi
printf '%s\n' "$rc" > "$out/suite-exit-code.txt"
exit "$rc"
