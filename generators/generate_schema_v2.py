
import argparse
from pathlib import Path

from pyspark.sql import functions as F
from config.spark import get_spark

ROOT = Path(__file__).resolve().parents[1]
LANDING = ROOT / "data" / "landing"


def generate_schema_v2(spark, rows):

    # Use the current Silver state to avoid
    # generating outdated source versions.
    orders = (
        spark.table("lakehouse.silver.orders")
        .filter(F.col("status") == "completed")
        .orderBy("order_id")
        .limit(rows)
    )

    updates = (
        orders

        .withColumn(
            "source_version",
            F.col("source_version") + 1
        )

        .withColumn(
            "schema_version",
            F.lit(2)
        )

        .withColumn(
            "event_type",
            F.lit("order_upsert")
        )

        .withColumn(
            "event_id",
            F.concat(
                F.lit("ORDER-"),
                F.col("order_id"),
                F.lit("-V"),
                F.col("source_version")
            )
        )

        .withColumn(
            "discount_code",
            F.when(
                F.col("order_id") % 2 == 0,
                F.lit("WELCOME10")
            ).otherwise(
                F.lit(None).cast("string")
            )
        )

        .withColumn(
            "sales_channel",
            F.when(
                F.col("order_id") % 3 == 0,
                "mobile"
            ).when(
                F.col("order_id") % 3 == 1,
                "web"
            ).otherwise("store")
        )

        .withColumn(
            "unit_price",
            F.col("unit_price").cast("string")
        )

        .withColumn(
            "order_date",
            F.col("order_date").cast("string")
        )

        .withColumn(
            "event_time",
            F.date_format(
                F.current_timestamp(),
                "yyyy-MM-dd'T'HH:mm:ss'Z'"
            )
        )
    )

    output = LANDING / "schema_v2" / "orders"

    updates.write.mode(
        "errorifexists"
    ).json(str(output))

    print("Schema version 2 batch generated.")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--rows",
        type=int,
        default=10000
    )

    args = parser.parse_args()

    spark = get_spark("GenerateSchemaV2")

    try:
        generate_schema_v2(spark, args.rows)
    finally:
        spark.stop()
