# measures the observed runtime of 2 table layouts

from statistics import median
from time import perf_counter
from config.spark import get_spark

spark = get_spark("PartitionBenchmark")

try:
    spark.sql("""
        create namespace if not exists
        lakehouse.benchmark
    """)

    spark.sql("""
        create or replace table
        lakehouse.benchmark.unpartitioned
        using iceberg as
        
        select *
        from lakehouse.silver.orders
    """)

    tables = [
        "lakehouse.benchmark.unpartitioned",
        "lakehouse.silver.orders"
    ]

    def query(table):
        return f"""
            select sum(quantity * unit_price)
            from {table}
            where order_date >= DATE '2025-06-01'
                and order_date < DATE '2025-07-01'
                and status = 'completed'
        """

    timings = {table: [] for table in tables}
    results = {}

    for table in tables:
        spark.sql(query(table)).collect()

        for i in range(6):
            sequence = tables if i % 2 == 0 else tables[::-1]
            for table in sequence:
                start = perf_counter()
                resutl = spark.sql(
                    query(table)
                ).first()[0]

                timings[table].append(
                    perf_counter() - start
                )

                results[table] = resutl

    assert results[tables[0]] == results[tables[1]]
    baseline = median(timings[tables[0]])
    optimized = median(timings[tables[1]])
    print("Unpartitioned:", baseline)
    print("Partitioned:", optimized)
    print("Observed speedup:", baseline / optimized)

finally:
    spark.stop()
