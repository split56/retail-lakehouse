
from pathlib import Path

from pyspark.sql import functions as F
from config.spark import get_spark

ROOT = Path(__file__).resolve().parents[1]
LANDING = ROOT / "data" / "landing"

spark = get_spark("GenerateIncremental")

try:
    original = spark.read.json(
        str(LANDING / "historical_1m" / "orders")
    )

    def cohort(start, end):
        return original.filter(
            F.col("order_id").between(
                10_000_000 + start,
                10_000_000 + end - 1
            )
        )

    corrections = (
        cohort(0, 50_000)
        .withColumn(
            "unit_price",
            (
                F.col("unit_price").cast("decimal(12,2)")
                * F.lit("0.90").cast("decimal(3,2)")
            ).cast("decimal(12,2)").cast("string")
        )
        .withColumn("source_version", F.lit(2))
        .withColumn(
            "event_id",
            F.concat(
                F.lit("ORDER-"),
                F.col("order_id"),
                F.lit("-V2")
            )
        )
        .withColumn(
            "event_time",
            F.lit("2026-01-02T10:00:00Z")
        )
    )

    cancellations = (
        cohort(50_000, 60_000)
        .withColumn("status", F.lit("cancelled"))
        .withColumn("source_version", F.lit(2))
        .withColumn(
            "event_id",
            F.concat(
                F.lit("ORDER-"),
                F.col("order_id"),
                F.lit("-V2")
            )
        )
        .withColumn(
            "event_time",
            F.lit("2026-01-02T11:00:00Z")
        )
    )

    duplicates = cohort(0, 10_000)

    updates = (
        corrections.unionByName(cancellations)
        .unionByName(duplicates)
    )

    refunds = cohort(60_000, 80_000).select(
        F.concat(
            F.lit("REFUND-"), F.col("order_id")
        ).alias("refund_id"),

        "order_id",

        F.lit("2.00").alias("refund_amount"),
        F.lit("2026-01-03").alias("refund_date"),
        F.lit("2026-01-03T09:00:00Z").alias("event_time"),

        F.lit(1).alias("schema_version"),
        F.lit("refund").alias("event_type")
    ).withColumn(
        "event_id",
        F.col("refund_id")
    )

    output = LANDING / "incremental_001"

    updates.write.mode("errorifexists").json(
        str(output / "orders")
    )

    refunds.write.mode("errorifexists").json(
        str(output / "refunds")
    )

    print("Incremental workload generated.")

finally:
    spark.stop()
