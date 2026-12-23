#!/usr/bin/env python3
"""Run broker-loss/ISR convergence with an ACK ledger and direct Kafka readback."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from experiment import Runner, now, save
from a4.model import canonical, fixture, key


class NativeBrokers:
    def __init__(self, rt, out):
        self.rt = rt
        self.out = out
        self.children = {}
        self.cp = str(rt / "jars" / "*")

    def prepare(self):
        for node in range(3):
            props = (self.rt / "native.properties").read_text()
            props = props.replace("node.id=0", f"node.id={node}").replace(
                "0@127.0.0.1:19093", ",".join(f"{i}@127.0.0.1:{19200 + i}" for i in range(3))
            ).replace("19092", str(19100 + node)).replace("19093", str(19200 + node))
            props = "\n".join(f"log.dirs={self.out / f'log-{node}'}" if l.startswith("log.dirs=")
                              else l for l in props.splitlines()) + "\n"
            props = props.replace("replication.factor=1", "replication.factor=3").replace(
                ".isr=1", ".isr=2")
            path = self.out / f"broker-{node}.properties"
            path.write_text(props)
            subprocess.run(["java", "-Xmx256m", "-cp", self.cp, "kafka.tools.StorageTool", "format",
                            "-t", "8KtW315HSd6a4gMZ_If8BA", "-c", str(path)],
                           check=True, stdout=sys.stdout)
        for node in range(3):
            self.start(node)

    def start(self, node):
        path = self.out / f"broker-{node}.properties"
        with (self.out / f"broker-{node}.log").open("ab") as stream:
            self.children[node] = subprocess.Popen(
                ["java", "-Xmx256m", "-cp", self.cp, "kafka.Kafka", str(path)],
                stdout=stream, stderr=subprocess.STDOUT)

    def stop(self, node):
        child = self.children.pop(node)
        child.terminate()
        try:
            return child.wait(timeout=25)
        except subprocess.TimeoutExpired:
            child.kill()
            return child.wait(timeout=10)

    def close(self):
        for process in self.children.values():
            process.terminate()
        codes = {}
        for node, process in list(self.children.items()):
            try:
                codes[node] = process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                codes[node] = process.wait(timeout=10)
        self.children.clear()
        save(self.out / "cleanup.json", {"broker_exit_codes": codes})


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("directory", type=Path)
    p.add_argument("--native-runtime", type=Path)
    args = p.parse_args()
    out = args.directory.resolve()
    out.mkdir(parents=True, exist_ok=False)
    native = None
    if args.native_runtime:
        native = NativeBrokers(args.native_runtime.resolve(), out)
        os.environ.update(A4_BOOTSTRAP="127.0.0.1:19100,127.0.0.1:19101,127.0.0.1:19102",
                          A4_PARTITIONS="3", A4_RF="3", A4_MIN_ISR="2",
                          A4_TOPIC="financial.bonus.v1", A4_GROUP_PREFIX="a4-bonus-native")
    runner = Runner(out, native is not None)
    if not native:
        if runner.ns != "a4-kafka-bonus" or runner.call(
            [*runner.k, "get", "ns", runner.ns, "-o", "jsonpath={.metadata.labels.a4-owner}"]
        ).strip() != "kafka-finance":
            raise RuntimeError("bonus needs the dedicated owned namespace")
        sts = json.loads(runner.call([*runner.k, "get", "sts", "kafka", "-o", "json"]))
        if sts["spec"]["replicas"] != 3:
            raise RuntimeError("bonus requires three configured brokers")

    stream_stop = threading.Event()
    ledger, sent = [], {}
    run = f"bonus-{uuid4().hex[:10]}"

    def produce():
        i = 0
        with (out / "ledger.jsonl").open("w") as log:
            while not stream_stop.is_set():
                i += 1
                event = fixture(run, i, str(i % 6))
                sent[i] = event
                entry = {"sequence": i, "event_id": event["event_id"], "attempted": now()}
                try:
                    entry.update(status="ACK", receipt=runner.tool("produce", events=[event])[0])
                except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
                    entry.update(status="UNKNOWN", error=type(exc).__name__)
                entry["completed"] = now()
                ledger.append(entry)
                log.write(json.dumps(entry) + "\n")
                log.flush()
                stream_stop.wait(0.18)

    def isr(count):
        return runner.eventually(lambda s: len(s["partitions"]) >= 3 and all(
            len(p["replicas"]) == 3 and len(p["isr"]) == count and p["leader"] >= 0
            for p in s["partitions"].values()), lambda: runner.tool("state"), timeout=100)

    worker = threading.Thread(target=produce)
    lost = False
    started = now()
    try:
        if native:
            native.prepare()
            for _ in range(25):
                try:
                    runner.call([sys.executable, "-m", "a4.service", "init-topic"])
                    break
                except subprocess.CalledProcessError:
                    time.sleep(1)
            else:
                raise RuntimeError("could not bootstrap replicated topic")
        prior = isr(3)
        save(out / "before.json", prior)
        worker.start()
        runner.eventually(lambda x: sum(e["status"] == "ACK" for e in x) >= 6, lambda: ledger)
        if native:
            stop = native.stop(2)
            save(out / "broker-stopped.json", {"node": 2, "exit_code": stop, "utc": now()})
        else:
            runner.call([*runner.k, "scale", "sts/kafka", "--replicas=2"])
        lost = True
        down = isr(2)
        save(out / "degraded.json", down)
        if any(2 in p["isr"] for p in down["partitions"].values()):
            raise RuntimeError("expected stopped replica 2 outside every ISR")
        degraded_at = now()
        runner.eventually(lambda x: sum(e["status"] == "ACK" and e["attempted"] >= degraded_at
                                        for e in x) >= 8, lambda: ledger)
        during = [e for e in ledger if e["status"] == "ACK"]
        readback = runner.tool("read", receipts=[e["receipt"] for e in during])
        for record, entry in zip(readback, during, strict=True):
            event = sent[entry["sequence"]]
            assert record["value_hex"] == canonical(event).hex()
            assert record["key_hex"] == key(event).hex()
        save(out / "degraded-readback.json", readback)
        if native:
            native.start(2)
        else:
            runner.call([*runner.k, "scale", "sts/kafka", "--replicas=3"])
        lost = False
        save(out / "recovered.json", isr(3))
        stream_stop.set()
        worker.join(timeout=25)
        if worker.is_alive():
            raise TimeoutError("producer did not finish")
        acked = [e for e in ledger if e["status"] == "ACK"]
        records = runner.tool("read", receipts=[e["receipt"] for e in acked])
        for record, entry in zip(records, acked, strict=True):
            assert record["value_hex"] == canonical(sent[entry["sequence"]]).hex()
            assert (record["partition"], record["offset"]) == (
                entry["receipt"]["partition"], entry["receipt"]["offset"])
        save(out / "recovered-readback.json", records)
        save(out / "result.json", {
            "status": "PASS_INTEGRATION" if native else "PASS_LIVE", "started": started,
            "ended": now(), "ack": len(acked), "unknown": len(ledger) - len(acked),
            "degraded_ack_checked": sum(e["attempted"] >= degraded_at for e in during),
            "readback_before_recovery": len(readback), "readback_after_recovery": len(records),
            "failure_model": "one broker stopped, other brokers retain their own log directories",
        })
    except Exception as exc:
        save(out / "result.json", {"status": "FAIL", "error": str(exc), "started": started, "ended": now()})
        raise
    finally:
        stream_stop.set()
        if worker.ident:
            worker.join(timeout=25)
        if native:
            native.close()
        elif lost:
            runner.call([*runner.k, "scale", "sts/kafka", "--replicas=3"])


if __name__ == "__main__":
    main()
