from config.spark import get_spark

spark = get_spark("setup_lakehouse")

for namespace in ["bronze","silver","gold"]:
    spark.sql(f"""
        create namespace if not exists 
        lakehouse.{namespace}
    """)

spark.sql("show namespaces in lakehouse").show()

for table in ["order_events","refund_events"]:
    spark.sql(f"""
        create table if not exists 
        lakehouse.bronze.{table} (
            delivery_id STRING,
            batch_id STRING,
            source_file STRING,
            raw_payload STRING,
            ingested_at TIMESTAMP
        )
        using iceberg
        partitioned by (days(ingested_at))
        TBLPROPERTIES (
            'format-version' = '2',
            'write.format.default' = 'parquet'
        )
    """)

spark.stop()