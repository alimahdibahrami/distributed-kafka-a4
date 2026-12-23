import json
import os
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg
from confluent_kafka import KafkaException

from a4.bus import SERVICES, TOPIC, Publisher, PublishUnknown, admin, init_topic
from a4.consumer import run
from a4.model import Invalid, log, validate
from a4.store import connect, migrate


def serve(role):
    halt = threading.Event()
    health = {"tick": time.monotonic(), "ready": False}
    publisher = Publisher() if role == "producer" else None
    publish_lock = threading.Lock()

    def check_dependencies():
        client = admin()
        while not halt.is_set():
            try:
                topic = client.list_topics(TOPIC, timeout=2).topics.get(TOPIC)
                ready = bool(topic and not topic.error and topic.partitions
                             and all(p.leader >= 0 for p in topic.partitions.values()))
                if not publisher:
                    with connect() as conn:
                        conn.execute("SELECT 1 FROM processed_events LIMIT 1")
                health["ready"] = ready
            except (KafkaException, psycopg.Error):
                health["ready"] = False
            halt.wait(2)

    class Handler(BaseHTTPRequestHandler):
        def setup(self):
            self.request.settimeout(5)
            super().setup()

        def reply(self, status, payload):
            body = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path not in ("/ready", "/live"):
                return self.reply(404, {"error": "not found"})
            alive = not halt.is_set() and (publisher is not None
                                            or time.monotonic() - health["tick"] < 90)
            ok = alive and (self.path == "/live" or health["ready"])
            self.reply(200 if ok else 503, {"ok": ok, "role": role})

        def do_POST(self):
            if self.path != "/events" or publisher is None:
                return self.reply(404, {"error": "not found"})
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 16384:
                    raise Invalid("invalid content length")
                event = validate(self.rfile.read(size))
            except (ValueError, TimeoutError) as exc:
                return self.reply(400, {"error": str(exc)})
            if not publish_lock.acquire(blocking=False):
                return self.reply(503, {"error": "producer busy; retry same event_id"})
            try:
                receipt = publisher.event(event)
            except (KafkaException, PublishUnknown, BufferError):
                return self.reply(503, {"error": "delivery unconfirmed; retry same event_id"})
            finally:
                publish_lock.release()
            log("acknowledged", **receipt)
            self.reply(201, receipt)

        def log_message(self, *_):
            pass

    signal.signal(signal.SIGTERM, lambda *_: halt.set())
    signal.signal(signal.SIGINT, lambda *_: halt.set())
    with ThreadingHTTPServer(("", int(os.getenv("A4_HTTP_PORT", "8080"))), Handler) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        threading.Thread(target=check_dependencies, daemon=True).start()
        try:
            if publisher:
                halt.wait()
            else:
                run(role, halt, health)
        finally:
            halt.set()
            server.shutdown()


def main():
    role = sys.argv[1]
    if role == "init-topic":
        init_topic()
    elif role == "migrate":
        migrate()
    elif role in ("producer", *SERVICES):
        serve(role)
    else:
        raise SystemExit("unknown role")


if __name__ == "__main__":
    main()
