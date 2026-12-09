
import argparse

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from config.spark import get_spark


ORDER_SCHEMA = """
    event_id STRING,
    schema_version INT,
    event_type STRING,
    order_id BIGINT,
    customer_id BIGINT,
    product_id BIGINT,
    quantity INT,
    unit_price STRING,
    order_date STRING,
    status STRING,
    source_version INT,
    event_time STRING,
    discount_code STRING,
    sales_channel STRING
"""

REFUND_SCHEMA = """
    event_id STRING,
    schema_version INT,
    event_type STRING,
    refund_id STRING,
    order_id BIGINT,
    refund_amount STRING,
    refund_date STRING,
    event_time STRING
"""

ORDER_COLUMNS = [
    "order_id",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price",
    "order_date",
    "status",
    "source_version",
    "event_id",
    "event_time",
    "discount_code",
    "sales_channel"
]

REFUND_COLUMNS = [
    "refund_id",
    "order_id",
    "refund_amount",
    "refund_date",
    "event_id"
]


# 1. Shared functions

def assert_empty(df, message):
    if df.limit(1).count():
        raise RuntimeError(message)


def read_events(spark, table, batch_id, schema):

    return (
        spark.table(f"lakehouse.bronze.{table}")
        .filter(F.col("batch_id") == batch_id)
        .withColumn(
            "event",
            F.from_json("raw_payload", schema)
        )
        .select(
            "delivery_id",
            "batch_id",
            "raw_payload",
            "event.*"
        )
    )


def quarantine(spark, df):

    rejected = (
        df.filter(F.col("reason").isNotNull())
        .select(
            "delivery_id",
            "batch_id",
            "raw_payload",
            "reason"
        )
        .withColumn(
            "rejected_at",
            F.current_timestamp()
        )
    )

    rejected.createOrReplaceTempView("rejected")

    spark.sql("""
        MERGE INTO lakehouse.silver.invalid_events t
        USING rejected s
        ON t.delivery_id = s.delivery_id

        WHEN NOT MATCHED THEN INSERT *
    """)


def check_event_conflicts(df):

    conflicts = (
        df.groupBy("event_id")
        .agg(
            F.countDistinct("raw_payload").alias("n")
        )
        .filter(F.col("n") > 1)
    )

    assert_empty(
        conflicts,
        "Conflicting payloads for identical event ID"
    )


# 2. Order transformation

def transform_orders(spark, batch_id):

    orders = read_events(
        spark, "order_events",
        batch_id, ORDER_SCHEMA
    )

    orders = (
        orders
        .withColumn(
            "unit_price",
            F.expr(
                "try_cast(unit_price AS DECIMAL(12,2))"
            )
        )
        .withColumn(
            "order_date",
            F.expr("try_cast(order_date AS DATE)")
        )
        .withColumn(
            "event_time",
            F.expr("try_cast(event_time AS TIMESTAMP)")
        )
    )

    classified = orders.withColumn(
        "reason",

        F.when(
            F.col("event_id").isNull()
            | (F.length(F.trim("event_id")) == 0),
            "Invalid event ID or malformed JSON"

        ).when(
            F.col("schema_version").isNull()
            | ~F.col("schema_version").isin(1, 2)
            | ~F.col("event_type").eqNullSafe(
                F.lit("order_upsert")
            ),
            "Unsupported event contract"
        ).when(
            (F.col("schema_version") == 2)
            & (
                F.col("sales_channel").isNull()
                | ~F.col("sales_channel").isin(
                    "web", "mobile", "store"
                )
            ),
            "Invalid sales channel"
        ).when(
            F.col("order_id").isNull()
            | (F.col("order_id") <= 0)
            | F.col("customer_id").isNull()
            | F.col("product_id").isNull(),
            "Invalid identifiers"

        ).when(
            F.col("quantity").isNull()
            | (F.col("quantity") <= 0),
            "Invalid quantity"

        ).when(
            F.col("unit_price").isNull()
            | (F.col("unit_price") < 0),
            "Invalid price"

        ).when(
            F.col("order_date").isNull()
            | F.col("event_time").isNull(),
            "Invalid date or timestamp"

        ).when(
            F.col("source_version").isNull()
            | (F.col("source_version") <= 0),
            "Invalid source version"

        ).when(
            F.col("status").isNull()
            | ~F.col("status").isin(
                "completed", "cancelled"
            ),
            "Invalid status"
        )
    )

    quarantine(spark, classified)

    valid = classified.filter(
        F.col("reason").isNull()
    )

    check_event_conflicts(valid)

    business_columns = [
        "customer_id",
        "product_id",
        "quantity",
        "unit_price",
        "order_date",
        "status",
        "discount_code",
        "sales_channel"
    ]

    # Check conflicting states within the batch.
    conflicts = (
        valid.groupBy("order_id", "source_version")
        .agg(
            F.countDistinct(
                F.struct(*business_columns)
            ).alias("n")
        )
        .filter(F.col("n") > 1)
    )

    assert_empty(
        conflicts,
        "Conflicting order versions"
    )

    current = spark.table(
        "lakehouse.silver.orders"
    )

    # Check incoming records against current state.
    same_version = (
        valid.alias("s")
        .join(
            current.alias("t"),
            (F.col("s.order_id") == F.col("t.order_id"))
            & (
                F.col("s.source_version")
                == F.col("t.source_version")
            )
        )
    )

    assert_empty(
        same_version.filter(
            ~F.struct(*[
                F.col(f"s.{c}").alias(c)
                for c in business_columns
            ]).eqNullSafe(
                F.struct(*[
                    F.col(f"t.{c}").alias(c)
                    for c in business_columns
                ])
            )
        ),
        "Incoming version conflicts with current state"
    )

    window = (
        Window.partitionBy("order_id")
        .orderBy(
            F.col("source_version").desc(),
            F.col("event_time").desc(),
            F.col("event_id").desc()
        )
    )

    latest = (
        valid.dropDuplicates(["event_id"])
        .withColumn(
            "rn",
            F.row_number().over(window)
        )
        .filter(F.col("rn") == 1)
        .select(*ORDER_COLUMNS)
    )

    latest.createOrReplaceTempView("incoming_orders")

    spark.sql("""
        MERGE INTO lakehouse.silver.orders t
        USING incoming_orders s
        ON t.order_id = s.order_id

        WHEN MATCHED
            AND s.source_version > t.source_version
        THEN UPDATE SET *

        WHEN NOT MATCHED
        THEN INSERT *
    """)

    print(f"Orders transformed: {batch_id}")


# 3. Refund transformation

def transform_refunds(spark, batch_id):

    refunds = read_events(
        spark, "refund_events",
        batch_id, REFUND_SCHEMA
    )

    refunds = (
        refunds
        .withColumn(
            "refund_amount",
            F.expr("""
                try_cast(
                    refund_amount AS DECIMAL(12,2)
                )
            """)
        )
        .withColumn(
            "refund_date",
            F.expr("try_cast(refund_date AS DATE)")
        )
    )

    classified = refunds.withColumn(
        "reason",

        F.when(
            F.col("event_id").isNull()
            | F.col("refund_id").isNull()
            | F.col("order_id").isNull(),
            "Missing refund identifiers"

        ).when(
            ~F.col("schema_version").eqNullSafe(F.lit(1))
            | ~F.col("event_type").eqNullSafe(
                F.lit("refund")
            ),
            "Unsupported refund contract"

        ).when(
            F.col("refund_amount").isNull()
            | (F.col("refund_amount") <= 0),
            "Invalid refund amount"

        ).when(
            F.col("refund_date").isNull(),
            "Invalid refund date"
        )
    )

    quarantine(spark, classified)

    valid = classified.filter(
        F.col("reason").isNull()
    )

    check_event_conflicts(valid)

    incoming = (
        valid.select(*REFUND_COLUMNS)
        .dropDuplicates()
    )

    current = spark.table(
        "lakehouse.silver.refunds"
    )

    prospective = (
        current.unionByName(incoming)
        .dropDuplicates()
    )

    # Ensure refund and event IDs are unique.
    for column in ["refund_id", "event_id"]:

        assert_empty(
            prospective.groupBy(column)
            .count()
            .filter(F.col("count") > 1),
            f"Conflicting {column}"
        )

    orders = spark.table(
        "lakehouse.silver.orders"
    )

    # Check referential integrity.
    assert_empty(
        prospective.join(
            orders,
            "order_id",
            "left_anti"
        ),
        "Refund references unknown order"
    )

    totals = prospective.groupBy("order_id").agg(
        F.sum("refund_amount").alias("total_refund")
    )

    checked = totals.join(orders, "order_id")

    assert_empty(
        checked.filter(
            (F.col("total_refund") >
             F.col("quantity") * F.col("unit_price"))
            | (F.col("status") != "completed")
        ),
        "Refund violates order value or status"
    )

    incoming.createOrReplaceTempView(
        "incoming_refunds"
    )

    spark.sql("""
        MERGE INTO lakehouse.silver.refunds t
        USING incoming_refunds s
        ON t.refund_id = s.refund_id

        WHEN NOT MATCHED THEN INSERT *
    """)

    print(f"Refunds transformed: {batch_id}")


def transform_batch(spark, batch_id):

    transform_orders(spark, batch_id)
    transform_refunds(spark, batch_id)


if __name__ == "__main__":

    parser = argparse.ArgumentParser()
    parser.add_argument("batch_id")
    args = parser.parse_args()

    spark = get_spark("SilverTransformation")

    try:
        transform_batch(spark, args.batch_id)
    finally:
        spark.stop()
