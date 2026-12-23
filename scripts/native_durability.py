"""Read back every acknowledged coordinate from the six native experiments."""
import json
from pathlib import Path
import sys

from a4.toolkit import read_records


def main(directory):
    receipts, expected = [], []
    for path in sorted(directory.glob("E*/observations.json")):
        data = json.loads(path.read_text())
        receipts.extend(data["receipts"])
        expected.extend(data["records"])
    if not receipts:
        raise RuntimeError("no ACK ledger to reconcile")
    records = read_records(receipts)
    if json.loads(json.dumps(records)) != expected:
        raise RuntimeError("Kafka ACK record bytes or coordinates changed on restart")
    return {"status": "PASS_INTEGRATION", "records_checked": len(records),
            "source_bundles": sorted(str(p.relative_to(directory)) for p in directory.glob("E*/observations.json")),
            "durability_scope": "single broker clean restart with same log directory",
            "readback": records}


if __name__ == "__main__":
    print(json.dumps(main(Path(sys.argv[1])), indent=2))
