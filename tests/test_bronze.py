from config.spark import get_spark

spark = get_spark("TestBronze")

try:
    orders = spark.table("lakehouse.bronze.order_events")
    refunds = spark.table("lakehouse.bronze.refund_events")

    assert orders.count() == 10
    assert refunds.count() == 2

    assert orders.select("delivery_id").distinct().count() == 10
    assert refunds.select("delivery_id").distinct().count() == 2

    orders.groupBy("batch_id").count().show()

    print("All Bronze tests passed.")

finally:
    spark.stop()