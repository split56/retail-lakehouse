
from decimal import Decimal
from config.spark import get_spark


def validate_silver(spark):

    orders = spark.table(
        "lakehouse.silver.orders"
    )

    refunds = spark.table(
        "lakehouse.silver.refunds"
    )

    assert orders.count() == (
        orders.select("order_id").distinct().count()
    )

    assert refunds.count() == (
        refunds.select("refund_id").distinct().count()
    )

    assert orders.filter("""
        quantity IS NULL OR quantity <= 0
        OR unit_price IS NULL OR unit_price < 0
        OR order_date IS NULL
    """).count() == 0

    assert refunds.join(
        orders, "order_id", "left_anti"
    ).count() == 0

    assert spark.sql("""
        SELECT r.order_id
        FROM (
            SELECT order_id, SUM(refund_amount) AS total
            FROM lakehouse.silver.refunds
            GROUP BY order_id
        ) r
        JOIN lakehouse.silver.orders o
            ON r.order_id = o.order_id
        WHERE r.total > o.quantity * o.unit_price
           OR o.status <> 'completed'
    """).count() == 0

    print("PASS: Silver quality checks")


def validate_fixture(spark):

    def scalar(query):
        return spark.sql(query).first()[0]

    checks = [
        (
            "Bronze order events",
            "SELECT COUNT(*) FROM lakehouse.bronze.order_events",
            10
        ),
        (
            "Silver order count",
            "SELECT COUNT(*) FROM lakehouse.silver.orders",
            5
        ),
        (
            "Completed orders",
            """
            SELECT COUNT(*)
            FROM lakehouse.silver.orders
            WHERE status = 'completed'
            """,
            4
        ),
        (
            "Refund count",
            "SELECT COUNT(*) FROM lakehouse.silver.refunds",
            2
        ),
        (
            "Invalid events",
            "SELECT COUNT(*) FROM lakehouse.silver.invalid_events",
            1
        ),
        (
            "Gross revenue",
            "SELECT SUM(gross_sales) FROM lakehouse.gold.daily_sales",
            Decimal("380.00")
        ),
        (
            "Total refunds",
            "SELECT SUM(refunds) FROM lakehouse.gold.daily_sales",
            Decimal("40.00")
        ),
        (
            "Net revenue",
            "SELECT SUM(net_sales) FROM lakehouse.gold.daily_sales",
            Decimal("340.00")
        ),
        (
            "Corrected order date",
            """
            SELECT COUNT(*)
            FROM lakehouse.silver.orders
            WHERE order_id = 1003
              AND order_date = DATE '2026-12-03'
            """,
            1
        )
    ]

    for name, query, expected in checks:

        actual = scalar(query)

        assert actual == expected, (
            f"{name}: expected {expected}, got {actual}"
        )

        print(f"PASS: {name}")


if __name__ == "__main__":

    spark = get_spark("ValidatePipeline")

    try:
        validate_silver(spark)

        print("All data quality tests passed.")

    finally:
        spark.stop()