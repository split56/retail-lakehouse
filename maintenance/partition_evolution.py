from config.spark import get_spark

TABLE = "lakehouse.benchmark.partition_evolution"

spark = get_spark("PartitionEvolution")

try:
    spark.sql("""
        create namespace if not exists 
        lakehouse.benchmark
    """)

    # monthly partitioned copy
    spark.sql(f"""
        create or replace table {TABLE}
        using iceberg
        
        partitioned by (months(order_date))
        
        TBLPROPERTIES ('format-version' = '2')

        AS SELECT *
        FROM lakehouse.silver.orders
    """)

    def inspect_files():

        spark.sql(f"""
            select 
                spec_id, 
                count(*) as file_count,
                sum(record_count) as records
            from {TABLE}.files
            group by spec_id
            order by spec_id
        """).show()

    def count_records():

        return spark.table(TABLE).count()

    initial_count = count_records()

    print("Before partition evolution:")
    inspect_files()

    # change partition specification
    spark.sql(f"""
        alter table {TABLE}
        replace partition field months(order_date)
        with days(order_date) 
    """)

    print("Immediately after partition evolution:")
    inspect_files()

    assert count_records() == initial_count

    # generate additional orders
    new_orders = (
        spark.table("lakehouse.silver.orders")
        .orderBy("order_id")
        .limit(1000)
        .selectExpr(
            "order_id + 1000000000 AS order_id",
            "customer_id",
            "product_id",
            "quantity",
            "unit_price",
            "date_add(DATE '2026-01-01', "
            "CAST(order_id % 10 AS INT)) AS order_date",
            "'completed' AS status",
            "1 AS source_version",
            "concat('PARTITION-TEST-', order_id) AS event_id",
            "current_timestamp() AS event_time",
            "discount_code",
            "sales_channel"
        )
    )

    added_count = new_orders.count()

    new_orders.writeTo(TABLE).append()

    # inspect old and new partition specs
    print("After partition evolution:")
    inspect_files()

    # validate data preservation
    final_count = count_records()

    assert final_count == initial_count + added_count

    specs = spark.sql(f"""
        select count(distinct spec_id) 
        from {TABLE}.files
    """).first()[0]

    assert specs == 2

    print("Initial records:", initial_count)
    print("Added records:", added_count)
    print("Final records:", final_count)
    print("Partition evolution successful.")

finally:
    spark.stop()

