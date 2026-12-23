"""Syntax, strict Kubernetes schema and result schema checks."""
import ast
import json
from pathlib import Path
import subprocess
import sys

import jsonschema
import yaml

ROOT = Path(__file__).resolve().parents[1]


def main(schemas, rendered):
    files = sorted(p for p in ROOT.rglob("*.py") if ".venv" not in p.parts)
    for file in files:
        ast.parse(file.read_text(), filename=str(file))
    print(f"PASS_STATIC {len(files)} Python modules")
    shells = sorted(p for p in ROOT.rglob("*.sh") if ".venv" not in p.parts)
    for file in shells:
        subprocess.run(["bash", "-n", file], check=True)
    print(f"PASS_STATIC {len(shells)} Bash scripts")
    for render in rendered:
        docs = list(yaml.safe_load_all(render.read_text()))
        for doc in docs:
            version = doc["apiVersion"].split("/")
            suffix = f"{version[0]}-{version[1]}" if len(version) == 2 else version[0]
            schema = schemas / f'{doc["kind"].lower()}-{suffix}.json'
            jsonschema.validate(doc, json.loads(schema.read_text()))
        print(f"PASS_STATIC {render.name}: {len(docs)} resources against Kubernetes 1.33.6")
    result_schema = json.loads((ROOT / "contracts/experiment_result.schema.json").read_text())
    evidence = sorted(ROOT.glob("experiments/E*/evidence/native/result.json"))
    for file in evidence:
        jsonschema.validate(json.loads(file.read_text()), result_schema)
    if evidence and len(evidence) != 6:
        raise ValueError("missing experiment result JSON")
    print(f"PASS_STATIC {len(evidence)} experiment result JSON documents")


if __name__ == "__main__":
    main(Path(sys.argv[1]), [Path(p) for p in sys.argv[2:]])
