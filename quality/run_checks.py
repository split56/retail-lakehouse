import argparse
import re

from config.spark import get_spark
from quality.checks import Rule, run_rules

ORDERS = "lakehouse.silver.orders"
REFUNDS = "lakehouse.silver.refunds"
INVALID = "lakehouse.silver.invalid_events"

BRONZE_ORDERS = "lakehouse.bronze.order_events"
BRONZE_REFUNDS = "lakehouse.bronze.refund_events"

GOLD = "lakehouse.gold.daily_sales"


def bronze_rules(batch_id):

    deliveries = f"""
        SELECT * FROM {BRONZE_ORDERS}
        WHERE batch_id = '{batch_id}'

        UNION ALL

        SELECT * FROM {BRONZE_REFUNDS}
        WHERE batch_id = '{batch_id}'
    """

    count_sql = f"""
        SELECT COUNT(*)
        FROM ({deliveries}) d
    """

    rules = [
        Rule(
            "B001",
            "Batch contains records",
            "SELECT 1",
            f"""
                SELECT CASE
                    WHEN ({count_sql}) = 0 THEN 1
                    ELSE 0
                END
            """
        ),
        Rule(
            "B003",
            "Nonempty raw payload",
            count_sql,
            f"""
                SELECT COUNT(*)
                FROM ({deliveries}) d
                WHERE raw_payload IS NULL
                   OR TRIM(raw_payload) = ''
            """
        )
    ]

    for name, table in [
        ("orders", BRONZE_ORDERS),
        ("refunds", BRONZE_REFUNDS)
    ]:

        rules.append(
            Rule(
                f"B002_{name}",
                f"Unique delivery IDs: {name}",
                f"SELECT COUNT(*) FROM {table}",
                f"""
                    SELECT COUNT(*)
                         - COUNT(DISTINCT delivery_id)
                    FROM {table}
                """
            )
        )

    return rules


def silver_rules(batch_id):

    order_count = f"SELECT COUNT(*) FROM {ORDERS}"
    refund_count = f"SELECT COUNT(*) FROM {REFUNDS}"

    return [

        Rule(
            "S001",
            "Unique order IDs",
            order_count,
            f"""
                SELECT COUNT(*)
                     - COUNT(DISTINCT order_id)
                FROM {ORDERS}
            """
        ),

        Rule(
            "S002",
            "Required order fields",
            order_count,
            f"""
                SELECT COUNT(*) FROM {ORDERS}
                WHERE order_id IS NULL
                   OR customer_id IS NULL
                   OR product_id IS NULL
                   OR quantity IS NULL
                   OR unit_price IS NULL
                   OR order_date IS NULL
                   OR event_id IS NULL
                   OR event_time IS NULL
            """
        ),

        Rule(
            "S003",
            "Valid quantity and price",
            order_count,
            f"""
                SELECT COUNT(*) FROM {ORDERS}
                WHERE quantity <= 0
                   OR unit_price < 0
            """
        ),

        Rule(
            "S004",
            "Valid status and version",
            order_count,
            f"""
                SELECT COUNT(*) FROM {ORDERS}
                WHERE status IS NULL
                   OR status NOT IN (
                       'completed', 'cancelled'
                   )
                   OR source_version IS NULL
                   OR source_version <= 0
            """
        ),

        Rule(
            "S005",
            "Refund referential integrity",
            refund_count,
            f"""
                SELECT COUNT(*)
                FROM {REFUNDS} r
                LEFT ANTI JOIN {ORDERS} o
                    ON r.order_id = o.order_id
            """
        ),

        Rule(
            "S006",
            "Refund amount and order status",
            order_count,
            f"""
                SELECT COUNT(*)
                FROM (
                    SELECT order_id,
                           SUM(refund_amount) AS total
                    FROM {REFUNDS}
                    GROUP BY order_id
                ) r

                JOIN {ORDERS} o
                    ON r.order_id = o.order_id

                WHERE r.total >
                      o.quantity * o.unit_price

                   OR o.status <> 'completed'
            """
        ),

        Rule(
            "S007",
            "Invalid event rate",
            f"""
                SELECT
                    (
                        SELECT COUNT(*)
                        FROM {BRONZE_ORDERS}
                        WHERE batch_id = '{batch_id}'
                    )
                    +
                    (
                        SELECT COUNT(*)
                        FROM {BRONZE_REFUNDS}
                        WHERE batch_id = '{batch_id}'
                    )
            """,
            f"""
                SELECT COUNT(*)
                FROM {INVALID}
                WHERE batch_id = '{batch_id}'
            """,
            severity="WARN",
            max_failure_rate=0.01
        ),

        Rule(
            "S008",
            "Unique refund IDs",
            refund_count,
            f"""
                SELECT COUNT(*)
                     - COUNT(DISTINCT refund_id)
                FROM {REFUNDS}
            """
        ),

        Rule(
            "S009",
            "Valid refund fields",
            refund_count,
            f"""
                SELECT COUNT(*) FROM {REFUNDS}
                WHERE refund_id IS NULL
                   OR order_id IS NULL
                   OR refund_amount IS NULL
                   OR refund_amount <= 0
                   OR refund_date IS NULL
                   OR event_id IS NULL
            """
        )
    ]


def gold_rules():

    expected_revenue = f"""
        SELECT
            COALESCE((
                SELECT SUM(quantity * unit_price)
                FROM {ORDERS}
                WHERE status = 'completed'
            ), 0)
            -
            COALESCE((
                SELECT SUM(r.refund_amount)
                FROM {REFUNDS} r
                JOIN {ORDERS} o
                    ON r.order_id = o.order_id
                WHERE o.status = 'completed'
            ), 0)
    """

    actual_revenue = f"""
        SELECT COALESCE(SUM(net_sales), 0)
        FROM {GOLD}
    """

    return [

        Rule(
            "G001",
            "Net revenue reconciliation",
            "SELECT 1",
            f"""
                SELECT CASE
                    WHEN ({expected_revenue})
                       = ({actual_revenue})
                    THEN 0 ELSE 1
                END
            """
        ),

        Rule(
            "G002",
            "Order count reconciliation",
            "SELECT 1",
            f"""
                SELECT CASE
                    WHEN (
                        SELECT COUNT(*)
                        FROM {ORDERS}
                        WHERE status = 'completed'
                    ) = (
                        SELECT COALESCE(
                            SUM(order_count), 0
                        )
                        FROM {GOLD}
                    )
                    THEN 0 ELSE 1
                END
            """
        ),

        Rule(
            "G003",
            "Unique daily sales dates",
            f"SELECT COUNT(*) FROM {GOLD}",
            f"""
                SELECT COUNT(*)
                     - COUNT(DISTINCT order_date)
                FROM {GOLD}
            """
        )
    ]


def validate_layer(spark, layer, batch_id):

    if not re.fullmatch(
        r"[A-Za-z0-9_-]+", batch_id
    ):
        raise ValueError("Invalid batch ID")

    if layer == "bronze":
        rules = bronze_rules(batch_id)

    elif layer == "silver":
        rules = silver_rules(batch_id)

    elif layer == "gold":
        rules = gold_rules()

    else:
        raise ValueError(f"Unknown layer: {layer}")

    run_rules(spark, batch_id, layer, rules)

if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "layer",
        choices=["bronze", "silver", "gold"]
    )

    parser.add_argument("batch_id")

    args = parser.parse_args()

    spark = get_spark(
        f"DataQuality-{args.layer}"
    )

    try:
        validate_layer(
            spark, args.layer, args.batch_id
        )
    finally:
        spark.stop()