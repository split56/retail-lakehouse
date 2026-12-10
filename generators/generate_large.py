# large scale generation for bigger size data
import argparse
from pathlib import Path

from pyspark.sql import functions as F
from config.spark import get_spark

ROOT = Path(__file__).resolve().parents[1]
LANDING = ROOT / "data" / "landing" / "historical"

def generate_orders(spark, n):

    orders = (
        spark.range(n)

        .withColumn(
            "order_id",
            F.col("id") + 10_000_000
        )

        .withColumn(
            "event_id",
            F.concat(
                F.lit("ORDER-"),
                F.col("order_id"),
                F.lit("-V1")
            )
        )

        .withColumn(
            "customer_id",
            (
                F.floor(
                    F.pow(F.rand(42), 2) * 50_000
                ) + 1
            ).cast("long")
        )

        .withColumn(
            "product_id",
            (
                F.floor(
                    F.pow(F.rand(43), 3) * 5_000
                ) + 1
            ).cast("long")
        )

        .withColumn(
            "quantity",
            (F.floor(F.rand(44) * 5) + 1).cast("int")
        )

        .withColumn(
            "unit_price",
            (F.rand(45) * 495 + 5)
            .cast("decimal(12,2)")
        )

        .withColumn(
            "order_date",
            F.expr("""
                date_add(
                    DATE '2025-01-01',
                    CAST(id % 365 AS INT)
                )
            """)
        )

        .withColumn(
            "event_time",
            F.col("order_date").cast("timestamp")
        )

        .withColumn("schema_version", F.lit(1))
        .withColumn("source_version", F.lit(1))
        .withColumn("event_type", F.lit("order_upsert"))
        .withColumn("status", F.lit("completed"))

        .drop("id")
    )

    return orders



if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--rows",
        type=int,
        default=1_000_000
    )

    parser.add_argument(
        "--batch-id",
        type=str,
        default="historical"
    )

    args = parser.parse_args()

    spark = get_spark("GenerateHistoricalOrders")

    try:
        output = (
            ROOT / "data" / "landing"
            / args.batch_id / "orders"
        )

        orders = generate_orders(spark, args.rows)

        orders.write.mode("errorifexists").json(str(output))

        print(f"Generated {args.rows:,} orders")
        print(f"Output: {output}")

    finally:
        spark.stop()
