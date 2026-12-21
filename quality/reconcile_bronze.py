import argparse

from pyspark.sql import functions as F

from config.spark import get_spark
from orchestration.manifests import load_manifest

BRONZE_ORDERS = "lakehouse.bronze.order_events"
BRONZE_REFUNDS = "lakehouse.bronze.refund_events"

def count_batch(spark, table, batch_id):
    return (
        spark.table(table).filter(F.col("batch_id") == batch_id).count()
    )

def reconcile(spark, batch_id):
    manifest = load_manifest(batch_id)
    if manifest["status"] != "READY":
        raise RuntimeError("Manifest not ready")

    checks = [
        (
            "orders",
            manifest["expected_orders"],
            count_batch(spark, BRONZE_ORDERS, batch_id)
        ),
        (
            "refunds",
            manifest["expected_refunds"],
            count_batch(spark, BRONZE_REFUNDS, batch_id)
        )
    ]

    failures = []

    for name, expected, actual in checks:
        passed = expected == actual
        status = "PASS" if passed else "FAIL"

        print(
            f"{name}: "
            f"expected={expected:,} | "
            f"actual={actual:,} | "
            f"{status}"
        )

        if not passed:
            failures.append(name)

    if failures:
        raise RuntimeError(
            f"Bronze reconciliation failed: {failures}"
        )

    print(f"Batch {batch_id}: reconciliation passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("batch_id")
    args = parser.parse_args()
    spark = get_spark("bronze_reconciliation")

    try:
        reconcile(spark, args.batch_id)
    finally:
        spark.stop()