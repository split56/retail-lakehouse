import argparse
import json

from orchestration.manifests import LANDING
from config.spark import get_spark

def count_records(spark, path):
    if not path.exists():
        raise FileNotFoundError(path)

    return spark.read.json(str(path)).count()

def create_manifest(spark, batch_id, sequence, no_refunds):
    batch_path = LANDING / batch_id
    output = batch_path / "manifest.json"

    if output.exists():
        raise FileExistsError(output)

    expected_orders = count_records(spark, batch_path / "orders")

    refunds_path = batch_path / "refunds"

    if no_refunds and not refunds_path.exists():
        expected_refunds = 0

    else:
        expected_refunds = count_records(spark, refunds_path)

    manifest = {
        "batch_id": batch_id,
        "sequence":sequence,
        "expected_orders":expected_orders,
        "expected_refunds":expected_refunds,
        "status":"READY"
    }

    temporary = output.with_suffix(".tmp")
    temporary.write_text(json.dumps(manifest, indent=4))

    temporary.replace(output)

    print(json.dumps(manifest, indent=4))
    print(f"Manifest created: {output}")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()
    parser.add_argument("batch_id")
    parser.add_argument("sequence", type=int)
    parser.add_argument("--no-refunds", action = "store_true")
    args = parser.parse_args()
    spark = get_spark("create_manifest")

    try:
        create_manifest(spark, args.batch_id, args.sequence, args.no_refunds)
    finally:
        spark.stop()

