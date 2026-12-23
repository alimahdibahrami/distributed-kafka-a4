"""Crash workers at the durable-side-effect / Kafka-offset boundary."""
from pathlib import Path
import sys
from uuid import uuid4

from experiment import Runner, save, settled
from a4.model import canonical, fixture


def run_fault(runner, variant):
    rid = f"fault-{variant}-{uuid4().hex[:8]}"
    good = fixture(rid, 1)
    target = {**good, "amount_minor": -1} if variant == "dlq" else good
    before = runner.snapshot(f"{variant}-before", rid)
    name, child = runner.native.spawn("analytics", crash=target["event_id"])
    runner.eventually(lambda s: any(m["instance"] == name
                                  for m in s["groups"]["analytics"]["members"]),
                      lambda: runner.tool("state"))
    if variant == "dlq":
        receipt = runner.tool("inject", key=b64(good["account_id"].encode()),
                              value=b64(canonical(target)))
    else:
        receipt = runner.tool("produce", events=[good])[0]
    exit_code = child.wait(timeout=50)
    assert exit_code == 86, exit_code
    runner.native.kill(name)
    crashed = runner.snapshot(f"{variant}-crashed", rid)
    position = crashed["kafka"]["groups"]["analytics"]["offsets"].get(str(receipt["partition"]), -1001)
    assert position <= receipt["offset"], (position, receipt)
    effect = "dead" if variant == "dlq" else "results"
    assert sum(row["service"] == "analytics" for row in crashed["db"][effect]) == 1
    runner.native.spawn("analytics")
    repaired = fixture(rid, 2)
    later = runner.tool("produce", events=[repaired])[0]
    after = settled(runner, rid, [repaired] if variant == "dlq" else [good, repaired], [receipt, later])
    outcome = "quarantined" if variant == "dlq" else "duplicate"
    attempts = [x for x in after["db"]["attempts"] if x["outcome"] == outcome
                and x["service"] == "analytics" and x["source_offset"] == receipt["offset"]
                and x["source_partition"] == receipt["partition"]]
    assert len(attempts) == (2 if variant == "dlq" else 1), attempts
    assert sum(row["service"] == "analytics" for row in after["db"][effect]) == (
        1 if variant == "dlq" else 2)
    return {"status": "PASS_INTEGRATION", "pre_crash": before, "crashed": crashed,
            "receipt": receipt, "crashed_process_exit": exit_code, "after_restart": after}


def b64(value):
    import base64
    return base64.b64encode(value).decode()


if __name__ == "__main__":
    directory = Path(sys.argv[1]).resolve()
    directory.mkdir()
    for variant in ("db", "dlq"):
        logs = directory / variant
        logs.mkdir()
        runner = Runner(logs, True)
        with runner.topology_guard():
            save(directory / f"{variant}.json", run_fault(runner, variant))
