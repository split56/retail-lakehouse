
from config.spark import get_spark

spark = get_spark("IcebergCompaction")

TABLE = "lakehouse.benchmark.small_files"

try:
    spark.sql("""
        CREATE NAMESPACE IF NOT EXISTS
        lakehouse.benchmark
    """)

    spark.sql(f"""
        CREATE OR REPLACE TABLE {TABLE} (
            id BIGINT,
            amount DECIMAL(12,2)
        )
        USING iceberg
    """)

    # Simulate frequent small writes.
    for i in range(20):

        (
            spark.range(i * 1000, (i + 1) * 1000)
            .selectExpr(
                "id",
                "CAST(10 AS DECIMAL(12,2)) AS amount"
            )
            .coalesce(1)
            .writeTo(TABLE)
            .append()
        )

    def file_count():

        return spark.sql(f"""
            SELECT COUNT(*)
            FROM {TABLE}.files
        """).first()[0]

    def totals():

        return spark.sql(f"""
            SELECT COUNT(*), SUM(amount)
            FROM {TABLE}
        """).first()

    before_files = file_count()
    before_totals = totals()

    spark.sql("""
        CALL lakehouse.system.rewrite_data_files(
            table => 'benchmark.small_files',
            strategy => 'binpack',
            options => map(
                'target-file-size-bytes', '16777216',
                'min-input-files', '2',
                'rewrite-all', 'true'
            )
        )
    """).show()

    after_files = file_count()
    after_totals = totals()

    assert before_totals == after_totals

    print("Before compaction:", before_files)
    print("After compaction:", after_files)
    print("Logical data unchanged:", after_totals)

finally:
    spark.stop()
