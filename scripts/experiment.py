#!/usr/bin/env python3
"""Live experiment runner and independent artifact verifier."""
import argparse
import base64
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
import traceback
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "source"))
from a4.model import canonical, fixture, key

IDS = tuple(f"E{i:02}" for i in range(1, 7))
SERVICES = ("analytics", "fraud")


def now():
    return datetime.now(timezone.utc).isoformat()


def save(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True, default=str) + "\n")


class Native:
    def __init__(self, directory):
        self.directory = directory
        self.children = {}
        self.serial = 0

    def spawn(self, role, delay=0, crash=None):
        self.serial += 1
        name = f"{role}-native-{self.serial}"
        env = {**os.environ, "A4_INSTANCE": name, "A4_HTTP_PORT": "0",
               "A4_PROCESS_DELAY": str(delay)}
        if crash:
            env.update(A4_TEST_MODE="1", A4_TEST_CRASH_EVENT=crash)
        with (self.directory / f"{name}.log").open("w") as output:
            child = subprocess.Popen([sys.executable, "-m", "a4.service", role], env=env,
                                     stdout=output, stderr=subprocess.STDOUT)
        self.children[name] = child
        return name, child

    def kill(self, name, hard=False):
        child = self.children.pop(name)
        if child.poll() is None:
            (child.kill if hard else child.terminate)()
        return child.wait(timeout=35)

    def resize(self, role, count, delay):
        for name in list(self.children):
            if name.startswith(role + "-"):
                self.kill(name)
        for _ in range(count):
            self.spawn(role, delay)

    def close(self):
        for name in list(self.children):
            self.kill(name)


class Runner:
    def __init__(self, directory, native):
        self.out = directory
        self.log = directory / "commands.jsonl"
        self.native = Native(directory) if native else None
        self.ns = os.getenv("A4_NAMESPACE", "a4-kafka-finance")
        self.context = os.getenv("A4_PROFILE", "a4-kafka")
        if self.native is None and not (self.ns.startswith("a4-") and self.context.startswith("a4-")):
            raise ValueError("use an isolated a4-* namespace and context")
        self.k = ["kubectl", "--context", self.context, "-n", self.ns]
        self.endpoint = (os.getenv("A4_NATIVE_HTTP", "http://127.0.0.1:18097/events")
                         if native else "http://producer:8080/events")

    def call(self, cmd, payload=None):
        result = subprocess.run(cmd, input=json.dumps(payload) if payload is not None else None,
                                text=True, capture_output=True, cwd=ROOT, timeout=180)
        with self.log.open("a") as stream:
            stream.write(json.dumps({"utc": now(), "argv": cmd, "input": payload,
                                     "code": result.returncode, "stdout": result.stdout,
                                     "stderr": result.stderr}) + "\n")
        result.check_returncode()
        return result.stdout

    def tool(self, action, **kwargs):
        command = [sys.executable if self.native else "python", "-m", "a4.toolkit", action]
        if self.native is None:
            command = [*self.k, "exec", "-i", "deploy/producer", "--", *command]
        return json.loads(self.call(command, kwargs))

    def snapshot(self, name, run):
        value = {"kafka": self.tool("state"), "db": self.tool("db", run=run)}
        save(self.out / f"{name}.json", value)
        return value

    def eventually(self, condition, action, timeout=85):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = action()
            if condition(value):
                return value
            time.sleep(0.6)
        raise TimeoutError(f"state did not converge: {str(value)[-1000:]}")

    def topology(self, count, delay):
        if self.native:
            self.native.resize("analytics", count, delay)
        else:
            if count:
                self.call([*self.k, "set", "env", "deploy/analytics", f"A4_PROCESS_DELAY={delay}"])
            self.call([*self.k, "scale", "deploy/analytics", f"--replicas={count}"])
            if count:
                self.call([*self.k, "rollout", "status", "deploy/analytics", "--timeout=150s"])
        return self.eventually(
            lambda s: len(s["groups"]["analytics"]["members"]) == count
            and s["groups"]["analytics"]["state"] == ("STABLE" if count else "EMPTY")
            and (not count or all(m["partitions"] for m in s["groups"]["analytics"]["members"])),
            lambda: self.tool("state"),
        )

    def kill(self, name):
        if self.native:
            return {"instance": name, "exit_code": self.native.kill(name, hard=True)}
        pod = json.loads(self.call([*self.k, "get", "pod", name, "-o", "json"]))
        if pod.get("metadata", {}).get("labels", {}).get("app") != "analytics":
            raise RuntimeError("refusing fault outside the analytics Deployment")
        self.call([*self.k, "delete", "pod", name, "--grace-period=0", "--force", "--wait=false"])
        return {"instance": name, "uid": pod["metadata"]["uid"]}

    @contextmanager
    def topology_guard(self):
        if self.native:
            self.native.spawn("fraud")
            try:
                yield
            finally:
                self.native.close()
        else:
            if self.call([*self.k, "get", "ns", self.ns, "-o",
                          "jsonpath={.metadata.labels.a4-owner}"]).strip() != "kafka-finance":
                raise RuntimeError("refusing to run against a namespace without the A4 owner label")
            before = json.loads(self.call([*self.k, "get", "deploy", "analytics", "-o", "json"]))
            env = before["spec"]["template"]["spec"]["containers"][0]["env"]
            prior = next((e["value"] for e in env if e["name"] == "A4_PROCESS_DELAY"), None)
            try:
                yield
            finally:
                self.call([*self.k, "set", "env", "deploy/analytics",
                           f"A4_PROCESS_DELAY={prior}" if prior is not None else "A4_PROCESS_DELAY-"])
                self.call([*self.k, "scale", "deploy/analytics",
                           f'--replicas={before["spec"]["replicas"]}'])
                self.call([*self.k, "rollout", "status", "deploy/analytics", "--timeout=150s"])


def settled(runner, run, events, receipts, minimum_attempts=None):
    expected = {e["event_id"] for e in events}
    floor = minimum_attempts or len(expected)

    def done(s):
        for role in SERVICES:
            group_state = s["kafka"]["groups"][role]
            if any(group_state["offsets"].get(str(r["partition"]), -1) <= r["offset"]
                   for r in receipts):
                return False
            if {x["event_id"] for x in s["db"]["results"] if x["service"] == role} != expected:
                return False
            if sum(x["service"] == role for x in s["db"]["attempts"]) < floor:
                return False
        return True

    def fetch():
        return {"kafka": runner.tool("state"), "db": runner.tool("db", run=run)}

    return runner.eventually(done, fetch)


def run_scenario(r, eid, run):
    spec = json.loads((ROOT / "experiments" / eid / "fixtures" / "scenario.json").read_text())
    r.topology(2 if eid in ("E01", "E02") else 1, 0.35 if eid == "E02" else 0)
    before = r.snapshot("before", run)
    events, receipts, extra = [], [], {}

    def publish(values):
        events.extend(values)
        receipts.extend(r.tool("produce", events=values))

    if eid in ("E01", "E02", "E04"):
        accounts = spec["accounts"]
        values = [fixture(run, seq * len(accounts) + i + 1, account, seq + 1)
                  for seq in range(spec["sequences"]) for i, account in enumerate(accounts)]
        publish(values[:spec["initial_batch"]] if eid == "E02" else values)
        if eid == "E02":
            def has_progress(snapshot):
                return bool([a for a in snapshot["attempts"] if a["service"] == "analytics"])

            r.eventually(has_progress, lambda: r.tool("db", run=run))
            during = r.snapshot("during", run)
            members = during["kafka"]["groups"]["analytics"]["members"]
            extra["during"] = during
            actor = next(a for a in reversed(during["db"]["attempts"]) if a["service"] == "analytics"
                         and any(m["instance"] == a["instance"] and a["source_partition"] in m["partitions"]
                                 for m in members))
            victim = actor["instance"]
            if not any(m["instance"] == victim for m in members):
                raise RuntimeError("selected victim must still own a partition")
            before_offset = int(during["kafka"]["groups"]["analytics"]["offsets"][
                str(actor["source_partition"])])
            survivor_attempts = sum(a["service"] == "analytics" for a in during["db"]["results"])
            if survivor_attempts >= len(events):
                raise RuntimeError("backlog already drained before fault")
            extra["fault"] = {**r.kill(victim), "partition": actor["source_partition"],
                              "before_offset": before_offset, "utc": now()}
            publish(values[spec["initial_batch"]:])
            after = r.eventually(lambda s: s["groups"]["analytics"]["state"] == "STABLE"
                                 and victim not in {m["instance"] for m in s["groups"]["analytics"]["members"]}
                                 and any(actor["source_partition"] in m["partitions"]
                                         for m in s["groups"]["analytics"]["members"]),
                                 lambda: r.tool("state"))
            save(r.out / "rebalance.json", after)
            extra["rebalance"] = after
    elif eid == "E03":
        event = fixture(run, 1)
        events.append(event)
        receipts.append(r.tool("http", url=r.endpoint, event=event))
        extra["initial"] = settled(r, run, events, receipts)
        duplicate = r.tool("produce", events=[event])[0]
        conflicting = {**event, "amount_minor": event["amount_minor"] + 1}
        conflict = r.tool("produce", events=[conflicting])[0]
        receipts += [duplicate, conflict]
        extra["conflicting"] = conflicting
    elif eid == "E05":
        first, last, repaired = [fixture(run, i) for i in (1, 3, 2)]
        publish([first])
        invalid = {**repaired, "amount_minor": -1}
        bad = r.tool("inject", key=base64.b64encode(key(invalid)).decode(),
                     value=base64.b64encode(canonical(invalid)).decode())
        receipts.append(bad)
        publish([last])
        isolated = settled(r, run, events, receipts, 3)
        extra["isolated"] = isolated
        entry = next(x for x in isolated["db"]["dead"] if x["service"] == "analytics")
        receipts.append(r.tool("recover", service="analytics", failure_id=entry["failure_id"],
                               event=repaired))
        events.append(repaired)
        extra["invalid"] = invalid
    else:
        publish([fixture(run, i) for i in (1, 2, 3)])
        extra["initial"] = settled(r, run, events, receipts)
        r.topology(0, 0)
        extra["empty"] = r.tool("state")
        target = receipts[0]
        extra["reset"] = r.tool("reset", service="analytics", partition=target["partition"],
                                offset=target["offset"])
        extra["after_reset"] = r.tool("state")
        r.topology(1, 0)
        r.eventually(lambda db: sum(a["outcome"] == "duplicate" and a["service"] == "analytics"
                                    for a in db["attempts"]) >= len(events),
                     lambda: r.tool("db", run=run))
    after = settled(r, run, events, receipts, {"E03": 3, "E05": 4}.get(eid))
    records = r.tool("read", receipts=receipts)
    return {"id": eid, "run": run, "events": events, "receipts": receipts, "records": records,
            "before": before, "after": after, **extra}


def assertions(bundle):
    data = bundle
    eid, events, receipts, records = (data[k] for k in ("id", "events", "receipts", "records"))
    groups = data["after"]["kafka"]["groups"]
    db = data["after"]["db"]
    rows, attempts, dead = (db[k] for k in ("results", "attempts", "dead"))
    expected_events = {e["event_id"]: e for e in events}
    out = []

    def check(name, observed, expected=True):
        out.append({"name": name, "status": "PASS" if observed == expected else "FAIL",
                    "observed": observed, "expected": expected, "evidence": ["observations.json"]})

    def cord(row):
        return row["source_partition"], row["source_offset"]

    spec = json.loads((ROOT / "experiments" / eid / "fixtures/scenario.json").read_text())
    run = data["run"]
    if eid in ("E01", "E02", "E04"):
        accounts = spec["accounts"]
        planned = [fixture(run, seq * len(accounts) + i + 1, account, seq + 1)
                   for seq in range(spec["sequences"]) for i, account in enumerate(accounts)]
    else:
        planned = [fixture(run, n) for n in {"E03": [1], "E05": [1,3,2], "E06": [1,2,3]}[eid]]
    check("complete scenario and run identity", events == planned and bool(events))
    if not events or not receipts or not records:
        check("non-empty evidence", False)
        return out
    check("unique ACKs on inspected topic", all(
        r["topic"] == data["after"]["kafka"]["topic"] and r["offset"] >= 0
        and str(r["partition"]) in data["after"]["kafka"]["partitions"] for r in receipts)
        and len({(r["partition"], r["offset"]) for r in receipts}) == len(receipts))
    positions = {r["event_id"]: (r["partition"], r["offset"])
                 for r in reversed(receipts) if "event_id" in r}
    check("DB rows match Kafka coordinates, accounts and sequences", all(
        cord(row) == positions.get(row["event_id"])
        and row["account_id"] == expected_events[row["event_id"]]["account_id"]
        and row["sequence_no"] == expected_events[row["event_id"]]["sequence_no"] for row in rows))
    check("all applied records linked to their actual Kafka payload", all(
        r.get("event_id", payload["event_id"]) == payload["event_id"]
        for r, payload in zip(receipts, [json.loads(bytes.fromhex(x["value_hex"])) for x in records])))
    check("empty isolated DB cohort", not any(data["before"]["db"].values()))
    check("three or more Kafka partitions", len(data["after"]["kafka"]["partitions"]) >= 3)
    check("distinct consumer groups", groups["analytics"]["group"] != groups["fraud"]["group"])
    check("all ACK coordinates independently read in Kafka",
          [(r["partition"], r["offset"]) for r in records],
          [(r["partition"], r["offset"]) for r in receipts])
    check("every Kafka payload equals independently generated sent JSON",
          [json.loads(bytes.fromhex(r["value_hex"])) for r in records],
          [*events, events[0], data["conflicting"]] if eid == "E03" else
          [events[0], data["invalid"], *events[1:]] if eid == "E05" else events)
    check("Kafka keys match account", all(
        bytes.fromhex(r["key_hex"]) == key(json.loads(bytes.fromhex(r["value_hex"]))) for r in records
    ))
    for role in SERVICES:
        service_rows = [x for x in rows if x["service"] == role]
        check(f"{role} exactly one result per expected event",
              sorted(x["event_id"] for x in service_rows), sorted(expected_events))
        check(f"{role} offsets cover every ACK coordinate", all(
            groups[role]["offsets"].get(str(r["partition"]), -1001) > r["offset"] for r in receipts))
        # Compute the expected values independently of production effects().
        expected_values = [(e["event_id"], (
            e["event_type"] == "withdrawal" and e["amount_minor"] >= 500000
            if role == "fraud" else e["amount_minor"] * (1 if e["event_type"] == "deposit" else -1)
        )) for e in events]
        check(f"{role} one applied attempt per expected coordinate",
              sorted((a["event_id"], cord(a)) for a in attempts
                     if a["service"] == role and a["outcome"] == "applied"),
              sorted((e, positions.get(e)) for e in expected_events))
        field = "delta_minor" if role == "analytics" else "flagged"
        check(f"{role} expected result values",
              sorted((x["event_id"], x[field]) for x in service_rows), sorted(expected_values))
    totals = {}
    for event in events:
        account = event["account_id"]
        net, count = totals.get(account, (0, 0))
        totals[account] = net + (event["amount_minor"] if event["event_type"] == "deposit" else -event["amount_minor"]), count + 1
    check("analytics persisted balance and event counts",
          {x["account_id"]: [int(x["net_minor"]), x["event_count"]] for x in db["totals"]},
          {k: list(v) for k, v in totals.items()})
    if eid == "E01":
        members = data["before"]["kafka"]["groups"]["analytics"]["members"]
        assigned = {m["instance"]: set(m["partitions"]) for m in members}
        actual = {a["instance"] for a in attempts if a["service"] == "analytics"
                  and a["outcome"] == "applied"
                  and a["source_partition"] in assigned.get(a["instance"], ())}
        check("stable non-overlapping ownership",
              data["before"]["kafka"]["groups"]["analytics"]["state"] == "STABLE" and
              sorted(p for m in members for p in m["partitions"]) ==
              sorted(map(int, data["before"]["kafka"]["partitions"])))
        check("parallel application from non-empty simultaneous assignments", len(actual) >= 2)
    elif eid == "E02":
        fault = data["fault"]
        during = data.get("during")
        if during:
            prior = during["kafka"]["groups"]["analytics"]
            applied = [x for x in during["db"]["attempts"] if x["service"] == "analytics"
                       and x["outcome"] == "applied"]
            check("active victim with backlog at pre-fault snapshot",
                  0 < len(applied) < spec["initial_batch"] and
                  any(a["instance"] == fault["instance"] and a["source_partition"] == fault["partition"]
                      for a in applied) and
                  any(m["instance"] == fault["instance"] and fault["partition"] in m["partitions"]
                      for m in prior["members"]) and
                  prior["offsets"][str(fault["partition"])] == fault["before_offset"])
        after = data["rebalance"]["groups"]["analytics"]["members"]
        check("victim removed; partition reassigned", fault["instance"] not in
              {m["instance"] for m in after} and any(fault["partition"] in m["partitions"] for m in after))
        check("different instance advances failed partition after fault", any(
            a["instance"] != fault["instance"] and a["service"] == "analytics"
            and a["source_partition"] == fault["partition"] and a["source_offset"] >= fault["before_offset"]
            and datetime.fromisoformat(str(a["attempted_at"])) >= datetime.fromisoformat(fault["utc"])
            for a in attempts))
    elif eid == "E03":
        check("duplicate acknowledged at distinct source position",
              len({(r["partition"], r["offset"]) for r in receipts}) == 3)
        check("duplicate and conflict at distinct positions in both services", all(
            {a["service"] for a in attempts if a["outcome"] == outcome and
             cord(a) == (r["partition"], r["offset"])} == set(SERVICES)
            for outcome, r in zip(("duplicate", "quarantined"), receipts[1:])))
        check("input conflict changes amount only", data["conflicting"] ==
              {**events[0], "amount_minor": events[0]["amount_minor"] + 1})
        check("effect snapshot unchanged after duplicate and conflict",
              [db["results"], db["totals"]],
              [data["initial"]["db"]["results"], data["initial"]["db"]["totals"]])
        check("both groups quarantine conflicting payload", sorted(x["service"] for x in dead
              if x["reason"] == "event_id payload conflict"), sorted(SERVICES))
    elif eid == "E04":
        for account in sorted({e["account_id"] for e in events}):
            source = [r for r in records if bytes.fromhex(r["key_hex"]).decode() == account]
            check(f"{account} one partition and monotonically increasing offsets",
                  len({r["partition"] for r in source}) == 1 and
                  [r["offset"] for r in source] == sorted({r["offset"] for r in source}))
            for role in SERVICES:
                applied = sorted([x for x in rows if x["service"] == role and x["account_id"] == account],
                                 key=lambda x: x["applied_order"])
                check(f"{account} {role} persisted application order",
                      [(x["sequence_no"], *cord(x)) for x in applied],
                      [(i, r["partition"], r["offset"]) for i, r in enumerate(source, 1)])
    elif eid == "E05":
        invalid = data["invalid"]
        bad = receipts[1]
        check("both groups retain byte-identical invalid payload with zero permanent retries",
              sorted(x["service"] for x in dead if x["payload_hex"] == canonical(invalid).hex()
                     and cord(x) == (bad["partition"], bad["offset"]) and x["retry_count"] == 0
                     and x["reason"] == "invalid amount_minor"), sorted(SERVICES))
        check("good neighbors apply while bad event remains isolated",
              sorted(x["event_id"] for x in data["isolated"]["db"]["results"]),
              sorted([events[0]["event_id"], events[1]["event_id"]] * 2))
        check("corrected record carries source reference", any(
            name == "a4-recovery" and bytes.fromhex(v).decode() in
            {f'{x["service"]}:{x["failure_id"]}' for x in dead} for name, v in records[-1]["headers"]))
    else:
        partition, offset = receipts[0]["partition"], receipts[0]["offset"]
        initial = data["initial"]["kafka"]["groups"]["analytics"]
        check("confirmed rewind of a stopped group", data["empty"]["groups"]["analytics"]["state"] == "EMPTY"
              and initial["offsets"][str(partition)] > offset
              and data["reset"] == {"group": initial["group"], "partition": partition, "next_offset": offset})
        check("reset with no live members", data["empty"]["groups"]["analytics"]["members"], [])
        check("reset readback targets original known position",
              data["after_reset"]["groups"]["analytics"]["offsets"][str(partition)], offset)
        check("same source coordinates actually replayed",
              sorted(cord(a) for a in attempts if a["service"] == "analytics" and a["outcome"] == "duplicate"),
              sorted((r["partition"], r["offset"]) for r in receipts))
        check("DB unchanged after offset restart", [db["results"], db["totals"]],
              [data["initial"]["db"]["results"], data["initial"]["db"]["totals"]])
    return out


def check_evidence(directory, bundle, live, context=None):
    """Match the snapshots to the actual captured commands. No new cluster calls here."""
    log = [json.loads(line) for line in (directory / "commands.jsonl").read_text().splitlines()]
    successful = [item for item in log if item["code"] == 0]
    def outputs(action):
        return [json.loads(x["stdout"]) for x in successful
                if x["argv"][-3:] == ["-m", "a4.toolkit", action]]
    if bundle["records"] not in outputs("read") or bundle["after"]["db"] not in outputs("db") or (
            bundle["after"]["kafka"] not in outputs("state")):
        raise ValueError("missing matching Kafka/DB command output")
    if bundle["id"] == "E02":
        during = json.loads((directory / "during.json").read_text())
        if during != bundle.setdefault("during", during) or during["db"] not in outputs("db"):
            raise ValueError("invalid pre-fault snapshot")
    if not live:
        if bundle["id"] == "E02" and bundle["fault"].get("exit_code") != -9:
            raise ValueError("native E02 has no killed process")
        return
    cluster = json.loads((directory / "cluster-before.json").read_text())
    if not cluster.get("items") or not context or not context.startswith("a4-"):
        raise ValueError("missing cluster inventory or context")
    commands = [x for x in successful if x["argv"][:4] == ["kubectl", "--context", context, "-n"]
                and x["argv"][4].startswith("a4-")]
    if not commands or len({x["argv"][4] for x in commands}) != 1 or len(commands) != len(successful):
        raise ValueError("inconsistent live command provenance")
    if bundle["id"] == "E02":
        fault = bundle["fault"]
        name = fault["instance"]
        if not (fault.get("uid") and any(
                x["argv"][5:8] == ["get", "pod", name] and
                json.loads(x["stdout"])["metadata"]["uid"] == fault["uid"] for x in commands)
                and any(x["argv"][5:8] == ["delete", "pod", name] for x in commands)):
            raise ValueError("E02 requires the selected Pod UID and successful kubectl deletion")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["run", "verify"])
    parser.add_argument("experiment", choices=IDS)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--native", action="store_true")
    opt = parser.parse_args()
    directory = opt.directory.resolve()
    if opt.mode == "verify":
        bundle = json.loads((directory / "observations.json").read_text())
        if bundle["id"] != opt.experiment:
            raise ValueError("wrong experiment evidence")
        recorded = json.loads((directory / "result.json").read_text())
        live = recorded["status"] == "PASS_LIVE"
        env = recorded["environment"]
        if (recorded["experiment_id"] != bundle["id"] or recorded["run_id"] != bundle["run"]
                or (live and not env.startswith("Minikube context "))
                or (not live and env != "native Kafka/PostgreSQL processes")):
            raise ValueError("result and evidence belong to different runs or environments")
        check_evidence(directory, bundle, live, env.removeprefix("Minikube context "))
        result = assertions(bundle)
        print(json.dumps(result, default=str, indent=2))
        return int(recorded["status"] not in {"PASS_LIVE", "PASS_INTEGRATION"}
                   or any(x["status"] != "PASS" for x in result))
    directory.mkdir(parents=True, exist_ok=False)
    started = now()
    run = f"{opt.experiment.lower()}-{uuid4().hex[:10]}"
    result = []
    errors = []
    try:
        runner = Runner(directory, opt.native)
        if not opt.native:
            (directory / "cluster-before.json").write_text(runner.call(
                [*runner.k, "get", "deploy,sts,pods,svc,pvc", "-o", "json"]))
        with runner.topology_guard():
            bundle = run_scenario(runner, opt.experiment, run)
            save(directory / "observations.json", bundle)
            check_evidence(directory, bundle, not opt.native, runner.context)
            result = assertions(bundle)
            if not opt.native:
                for role in SERVICES:
                    (directory / f"{role}.log").write_text(runner.call(
                        [*runner.k, "logs", "-l", f"app={role}", "--tail=300", "--prefix=true"]))
                (directory / "events.log").write_text(runner.call(
                    [*runner.k, "get", "events", "--sort-by=.lastTimestamp"]))
    except Exception as exc:
        traceback.print_exc()
        errors.append(type(exc).__name__ + ": " + str(exc))
    passed = not errors and bool(result) and all(x["status"] == "PASS" for x in result)
    if errors:
        result.append({"name": "runner and cleanup completed", "status": "FAIL",
                       "observed": errors, "expected": [], "evidence": ["commands.jsonl"]})
    revision = hashlib.sha256(b"".join(p.read_bytes() for p in sorted((ROOT / "source").rglob("*.py"))))
    save(directory / "result.json", {
        "experiment_id": opt.experiment, "run_id": run, "started_utc": started, "ended_utc": now(),
        "environment": ("native Kafka/PostgreSQL processes" if opt.native else
                        f"Minikube context {runner.context if 'runner' in locals() else 'unknown'}"),
        "source_revision": revision.hexdigest(), "assertions": result,
        "status": ("PASS_INTEGRATION" if opt.native else "PASS_LIVE") if passed else "FAIL",
        "evidence_paths": sorted(p.name for p in directory.iterdir()),
        "limitations": ["Native E02 terminates a process and does not exercise Kubernetes Pod lifecycle."]
        if opt.native and opt.experiment == "E02" else [],
    })
    return int(not passed)


if __name__ == "__main__":
    sys.exit(main())
