import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch, MagicMock

from a4 import bus, consumer, toolkit

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import experiment


class ReviewTests(unittest.TestCase):
    def archive(self, eid, file="observations.json"):
        return json.loads((ROOT / "experiments" / eid / "evidence/native" / file).read_text())

    def test_native_cannot_be_promoted_by_editing_status(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = self.archive("E02", "result.json")
            result["status"] = "PASS_LIVE"
            experiment.save(Path(tmp) / "observations.json", self.archive("E02"))
            experiment.save(Path(tmp) / "result.json", result)
            rc = subprocess.run([sys.executable, "scripts/experiment.py", "verify", "E02", tmp],
                                cwd=ROOT, capture_output=True)
            self.assertNotEqual(rc.returncode, 0)

    def test_missing_account_series(self):
        b = self.archive("E04")
        b["events"] = b["receipts"] = b["records"] = []
        for field in b["after"]["db"]:
            b["after"]["db"][field] = []
        self.assertTrue(any(x["status"] == "FAIL" for x in experiment.assertions(b)))

    def test_missing_source_link(self):
        b = self.archive("E01")
        b["after"]["db"]["results"][0]["source_offset"] = -22
        self.assertTrue(any(x["status"] == "FAIL" for x in experiment.assertions(b)))

    def test_wrong_role_replay(self):
        b = self.archive("E03")
        for a in b["after"]["db"]["attempts"]:
            if a["outcome"] == "duplicate":
                a["service"] = "fraud"
        self.assertTrue(any(x["status"] == "FAIL" for x in experiment.assertions(b)))

    @patch("a4.bus.admin")
    def test_partition_minimum(self, admin):
        with patch.dict("os.environ", A4_PARTITIONS="2"):
            with self.assertRaises((ValueError, RuntimeError)):
                bus.init_topic()
        admin.return_value.create_topics.assert_not_called()

    @patch("a4.toolkit.Consumer")
    @patch("a4.toolkit.members", return_value={"state":"EMPTY", "members":[]})
    @patch("a4.toolkit.admin")
    def test_replay_cannot_skip_unread_offsets(self, admin, members, reader):
        reader.return_value.get_watermark_offsets.return_value = (0, 40)
        gid = bus.group("analytics")
        c = admin.return_value
        p = toolkit.TopicPartition(bus.TOPIC, 1, 8)
        c.list_consumer_group_offsets.return_value = {gid: MagicMock()}
        c.list_consumer_group_offsets.return_value[gid].result.return_value.topic_partitions = [p]
        with self.assertRaises((ValueError, RuntimeError)):
            toolkit.reset("analytics", 1, 12)
        c.alter_consumer_group_offsets.assert_not_called()

    @patch("a4.consumer.Consumer")
    @patch("a4.consumer.persist", side_effect=RuntimeError("DB or DLQ failed"))
    def test_no_commit_before_durable_result(self, persist, factory):
        c = factory.return_value
        c.poll.return_value.error.return_value = None
        with self.assertRaisesRegex(RuntimeError, "DB or DLQ"):
            consumer.run("analytics", threading.Event(), {})
        c.commit.assert_not_called()
        c.close.assert_called_once()

    @patch("a4.consumer.Consumer")
    @patch("a4.consumer.persist", return_value=("applied", 0))
    def test_unconfirmed_commit_stops_polling(self, persist, factory):
        c = factory.return_value
        c.poll.return_value.error.return_value = None
        c.poll.return_value.value.return_value = b"{}"
        c.commit.return_value = []
        with self.assertRaisesRegex(RuntimeError, "unconfirmed"):
            consumer.run("analytics", threading.Event(), {})
        c.poll.assert_called_once()
        c.commit.assert_called_once_with(message=c.poll.return_value, asynchronous=False)

    def test_live_e02_requires_pod_delete_evidence(self):
        # Offline fixture only. No cluster commands are executed.
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            data = self.archive("E02")
            data["fault"] = {**data["fault"], "uid": "fixture-pod"}
            data["fault"].pop("exit_code")
            during = self.archive("E02", "during.json")
            experiment.save(d / "during.json", during)
            experiment.save(d / "cluster-before.json", {"items":[{"kind":"Deployment"}]})
            name = data["fault"]["instance"]
            entries = []
            def capture(cmd, obj):
                entries.append(json.dumps(dict(code=0, argv=["kubectl","--context","a4-test","-n","a4-test",*cmd],
                                               stdout=json.dumps(obj))))
                (d / "commands.jsonl").write_text("\n".join(entries))
            for action, out in (("read",data["records"]),("db",during["db"]),
                                ("db",data["after"]["db"]),("state",data["after"]["kafka"])):
                capture(["exec","-i","deploy/producer","--","python","-m","a4.toolkit",action], out)
            capture(["get","pod",name,"-o","json"], {"metadata":{"uid":"fixture-pod"}})
            with self.assertRaisesRegex(ValueError, "deletion"):
                experiment.check_evidence(d,data,True,"a4-test")
            capture(["delete","pod",name], {})
            experiment.check_evidence(d,data,True,"a4-test")
