from config.spark import get_spark
from pipelines.transform_silver import transform_orders
from pipelines.transform_silver import transform_refunds
from pipelines.build_gold import build_gold
from tests.validate_pipeline import validate_silver

spark = get_spark("ProcessStreamBatches")

try:
    batches = spark.sql("""
        select distinct batch_id
        from (
            select batch_id
            from lakehouse.bronze.order_events
            
            union all
            
            select batch_id
            from lakehouse.bronze.refund_events
        )
        where batch_id like 'kafka-%'
        order by batch_id
    """).collect()

    # process orders first so that referenced orders exist before processing refunds
    for row in batches:
        transform_orders(spark, row["batch_id"])

    for row in batches:
        transform_refunds(spark, row["batch_id"])

    validate_silver(spark)
    build_gold(spark)

finally:
    spark.stop()