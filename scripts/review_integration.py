"""Additional R1 checks on a private native suite after stopping the suite processes."""
import os
import sys
import time
from pathlib import Path
from uuid import uuid4

from experiment import Runner, save
from a4.bus import init_topic
from a4.model import fixture, Record
from a4.store import connect, migrate
from a4.toolkit import recover


def review(directory):
    if os.getenv("A4_BOOTSTRAP") != "127.0.0.1:19092" or "@127.0.0.1:15432/" not in os.environ["A4_DATABASE_URL"]:
        raise RuntimeError("run on the private native test database and broker only")
    run = "r1-" + uuid4().hex[:8]
    directory.mkdir()
    with connect() as db:
        prior = db.execute("SELECT COUNT(*) AS n FROM processed_events").fetchone()["n"]
    migrate()
    migrate()
    with connect() as db:
        consistent = db.execute("""SELECT count(*) AS n FROM processed_events p JOIN event_identities i
                                   USING(event_id,payload_hash)""").fetchone()["n"]
    assert prior > 0 and prior == consistent
    for _ in range(2):
        assert len(init_topic().partitions) == 3
    r = Runner(directory, True)
    a = fixture(run, 1)
    with r.topology_guard():
        r.topology(1, 0)
        first = r.tool("produce", events=[a])[0]
        for i in range(2, 45):
            other = dict(a, account_id=run+"-"+str(i), amount_minor=5)
            second = r.tool("produce", events=[other])[0]
            if second["partition"] != first["partition"]:
                break
        assert first["partition"] != second["partition"]
        bad = r.tool("inject", key="aw==", value="ew==")
        fid = Record(bad["topic"], bad["partition"], bad["offset"], None, None).failure_id
        for role in ("analytics", "fraud"):
            r.eventually(lambda x: len(x) == 1, lambda: r.tool("dlq", service=role, failure_id=fid))
        repair = fixture(run, 100, "repaired")
        fixes = [recover(role, fid, repair) for role in ("analytics", "fraud")]
        try:
            recover("analytics", fid, fixture(run, 101))
        except ValueError as exc:
            refused = str(exc)
        else:
            raise AssertionError("a second repair identity was allowed")
        final = r.eventually(lambda db: len(db["results"]) == 4 and len(db["dead"]) >= 2
                             and sum(t["outcome"] == "duplicate" for t in db["attempts"]) >= 2,
                             lambda: r.tool("db", run=run))
        winner = {x["account_id"] for x in final["results"] if x["event_id"] == a["event_id"]}
        assert len(winner) == 1
        assert {x["service"] for x in final["dead"]} == {"analytics", "fraud"}
        assert all(t["event_count"] == 1 for t in final["totals"])
        assert len(final["totals"]) == 2
        data = r.snapshot("final", run)
        save(directory / "result.json", dict(status="PASS_INTEGRATION", run=run, previous_rows=prior,
             backfilled=consistent, distinct_partitions=[first,second], winner=list(winner),
             invalid=bad, retry_receipts=fixes, changed_repair_rejected=refused, totals=final["totals"]))


if __name__ == "__main__":
    review(Path(sys.argv[1]).resolve())
