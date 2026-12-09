
from decimal import Decimal

from config.spark import get_spark
from pipelines.build_gold import build_gold
from tests.validate_pipeline import validate_fixture

spark = get_spark("TestRollback")

try:
    snapshot_id = spark.sql("""
        SELECT snapshot_id
        FROM lakehouse.silver.orders.history
        ORDER BY made_current_at DESC
        LIMIT 1
    """).first()["snapshot_id"]

    print("Saved snapshot:", snapshot_id)

    try:
        # Simulate an accidental update.
        spark.sql("""
            UPDATE lakehouse.silver.orders
            SET unit_price = 0
            WHERE status = 'completed'
        """)

        result = spark.sql("""
            SELECT SUM(quantity * unit_price)
            FROM lakehouse.silver.orders
            WHERE status = 'completed'
        """).first()[0]

        assert result == Decimal("0.00")

        print("Incorrect write detected.")

    finally:
        spark.sql(f"""
            CALL lakehouse.system.rollback_to_snapshot(
                table => 'silver.orders',
                snapshot_id => {snapshot_id}
            )
        """).show()

    build_gold(spark)
    validate_fixture(spark)

    print("Rollback successful.")

finally:
    spark.stop()
