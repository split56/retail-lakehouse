from config.spark import get_spark

spark = get_spark("setup_lakehouse")

def setup_tables(spark):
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

    # silver orders
    spark.sql("""
        CREATE TABLE IF NOT EXISTS
        lakehouse.silver.orders (
            order_id BIGINT,
            customer_id BIGINT,
            product_id BIGINT,
            quantity INT,
            unit_price DECIMAL(12,2),
            order_date DATE,
            status STRING,
            source_version INT,
            event_id STRING,
            event_time TIMESTAMP,
            discount_code STRING,
            sales_channel STRING
        )
        USING iceberg
        PARTITIONED BY (months(order_date))
        TBLPROPERTIES (
            'format-version' = '2',
            'write.merge.mode' = 'copy-on-write'
        )
    """)

    # silver refunds
    spark.sql(f"""
        create table if not exists 
        lakehouse.silver.refunds(
            refund_id STRING,
            order_id BIGINT,
            refund_amount DECIMAL(12,2),
            refund_date DATE,
            event_id STRING
        )
        using iceberg
        partitioned by (months(refund_date))
        TBLPROPERTIES ("format-version" = '2')
    """)

    #Quarantine
    spark.sql(f"""
        create table if not exists 
        lakehouse.silver.invalid_events(
            delivery_id STRING,
            batch_id STRING,
            reason STRING,
            rejected_at TIMESTAMP
        )
        using iceberg
    """)

    spark.sql(f"""
        create namespace if not exists 
        lakehouse.audit
    """)

    spark.sql("""
        create table if not exists 
        lakehouse.audit.quality_results (
            run_id STRING,
            batch_id STRING,
            layer STRING,
            rule_id STRING,
            rule_name STRING,
            severity STRING,
            checked_records BIGINT,
            failed_records BIGINT,
            status STRING,
            checked_at TIMESTAMP
        )
        using iceberg
        partitioned by (days(checked_at))
        TBLPROPERTIES ('format-version' = '2')
    """)

if __name__ == "__main__":
    spark = get_spark("setup_lakehouse")

    try:
        setup_tables(spark)
        spark.sql("show namespaces in lakehouse").show()
        print("Lakehouse tables created.")
    finally:
        spark.stop()