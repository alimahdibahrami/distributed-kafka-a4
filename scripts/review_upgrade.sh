#!/usr/bin/env bash
# Run only on a stopped, isolated native suite with populated DB and matching broker logs.
set -euo pipefail
cd "$(dirname "$0")/.."
rt=$(realpath "${A4_NATIVE_RUNTIME:?point to the existing native test runtime}")
out=$(realpath -m "${1:?provide new directory}")
mkdir "$out"
export PYTHONPATH=$PWD/source PYTHONDONTWRITEBYTECODE=1 LD_LIBRARY_PATH="$rt/lib"
export A4_BOOTSTRAP=127.0.0.1:19092 A4_DATABASE_URL="postgresql://$(id -un)@127.0.0.1:15432/postgres"
export A4_GROUP_PREFIX="a4-upgrade-$(date +%s)"
python - <<'PORTS'
import socket
for port in (15432, 19092, 19093):
    with socket.socket() as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", port))
PORTS
java -Xmx384m -cp "$rt/jars/*" kafka.Kafka "$rt/native.properties" > "$out/kafka.log" 2>&1 &
broker=$!
"$rt/bin/postgres" -D "$rt/pgdata" -h 127.0.0.1 -p 15432 -c unix_socket_directories= > "$out/postgres.log" 2>&1 &
pg=$!
trap 'kill "$broker" "$pg" 2>/dev/null || true; wait || true' EXIT
for _ in {1..35}; do
  kill -0 "$broker" "$pg"
  if python -c 'import socket; [socket.create_connection(("127.0.0.1", p), .5).close() for p in (19092,15432)]' 2>/dev/null; then break; fi
  sleep 1
done
kill -0 "$broker" "$pg"
python scripts/review_integration.py "$out/check"
