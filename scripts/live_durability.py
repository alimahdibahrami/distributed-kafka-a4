"""Scoped Kafka Pod restart test with PVC identity and ACK ledger readback."""
import json
from pathlib import Path
import sys
from uuid import uuid4

from experiment import Runner, fixture, save


def main(out):
    out.mkdir(parents=True, exist_ok=False)
    runner = Runner(out, False)
    if runner.call([*runner.k, "get", "ns", runner.ns, "-o",
                    "jsonpath={.metadata.labels.a4-owner}"]).strip() != "kafka-finance":
        raise RuntimeError("namespace is not owned by A4")
    sts = json.loads(runner.call([*runner.k, "get", "sts", "kafka", "-o", "json"]))
    if sts["spec"]["replicas"] != 1 or runner.ns == "a4-kafka-bonus":
        raise RuntimeError("use the single-broker core profile")
    ownership = [
        [*runner.k, "get", "pod", "kafka-0", "-o", "jsonpath={.metadata.uid}"],
        [*runner.k, "get", "pvc", "data-kafka-0", "-o", "jsonpath={.metadata.uid}"],
    ]
    old_pod, old_pvc = (runner.call(command) for command in ownership)
    run = f"persist-{uuid4().hex[:10]}"
    events = [fixture(run, i, str(i)) for i in range(1, 10)]
    receipts = runner.tool("produce", events=events)
    before = runner.tool("read", receipts=receipts)
    save(out / "before.json", {"receipts": receipts, "records": before,
                               "pod_uid": old_pod, "pvc_uid": old_pvc})
    runner.call([*runner.k, "delete", "pod", "kafka-0", "--wait=true", "--timeout=90s"])
    # StatefulSet rollout status can still report the old ready count right after deletion.
    runner.eventually(lambda uid: bool(uid.strip()) and uid != old_pod,
                      lambda: runner.call([*ownership[0], "--ignore-not-found"]), timeout=120)
    runner.call([*runner.k, "wait", "pod/kafka-0", "--for=condition=Ready", "--timeout=150s"])
    runner.call([*runner.k, "rollout", "status", "sts/kafka", "--timeout=150s"])
    new_pod, new_pvc = (runner.call(command) for command in ownership)
    if not all((old_pod, new_pod, old_pvc, new_pvc)) or new_pod == old_pod or new_pvc != old_pvc:
        raise RuntimeError("expected new pod UID and stable PVC UID")
    after = runner.tool("read", receipts=receipts)
    if after != before:
        raise RuntimeError("ACK coordinate readback changed after broker Pod restart")
    save(out / "result.json", {"status": "PASS_LIVE", "new_pod_uid": new_pod,
                               "pvc_uid": new_pvc, "records": after, "count": len(after)})


if __name__ == "__main__":
    directory = Path(sys.argv[1]).resolve()
    try:
        main(directory)
    except Exception as exc:
        if directory.exists() and not (directory / "result.json").exists():
            save(directory / "result.json", {"status": "FAIL", "reason": str(exc)})
        raise
