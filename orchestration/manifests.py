import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LANDING = ROOT / "data" / "landing"

def load_manifest(batch_id):

    if not re.fullmatch(r"[A-Za-z0-9_-]+", batch_id):
        raise ValueError(f"Invalid batch_id: {batch_id}")

    path = LANDING / batch_id / "manifest.json"

    with path.open() as file:
        manifest = json.load(file)

    required = {
        "batch_id",
        "sequence",
        "expected_orders",
        "expected_refunds",
        "status"
    }

    missing = required - manifest.keys()

    if missing:
        raise ValueError(f"Missing fields: {missing}")

    if manifest["batch_id"] != batch_id:
        raise ValueError("Manifest batch ID mismatch")

    for field in (
        "sequence",
        "expected_orders",
        "expected_refunds"
    ):
        value = manifest[field]

        if type(value) is not int or value < 0:
            raise ValueError(f"Invalid value{field}: {value}")

    return manifest

def discover_ready_batches():
    ready = []
    for path in LANDING.glob("*/manifest.json"):
        manifest = load_manifest(path.parent.name)
        if manifest["status"] == "READY":
            ready.append(manifest)

    sequences = [m["sequence"] for m in ready]

    if len(sequences) != len(set(sequences)):
        raise ValueError("Duplicate batch sequences")

    return sorted(
        ready,
        key=lambda m : m['sequence']
    )

if __name__ == "__main__":
    for manifest in discover_ready_batches():
        print(manifest)