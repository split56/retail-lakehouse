from pathlib import Path

from pyspark.sql import functions as F
from config.spark import get_spark

ROOT = Path(__file__).resolve().parents[1]

spark = get_spark(
    "LakehouseStreaming",
    kafka = True
)

TOPICS = {
    "lakehouse.orders.v1": "order_events",
    "lakehouse.refunds.v1": "refund_events"
}

source = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        "localhost:9092"
    )
    .option("subscribe",",".join(TOPICS))
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "true")
    .option("maxOffsetsPerTrigger", "10000")
    .load()
)


def write_batch(df, batch_number):

    batch_spark = df.sparkSession

    batch_id = f"kafka-{batch_number:012d}"

    for topic, table in TOPICS.items():

        bronze = (
            df.filter(F.col("topic") == topic)

            .withColumn(
                "source_file",
                F.concat_ws(
                    "/",
                    F.lit("kafka:/"),
                    "topic",
                    "partition"
                )
            )

            .withColumn(
                "delivery_id",
                F.sha2(
                    F.to_json(F.struct(
                        "topic",
                        "partition",
                        "offset"
                    )),
                    256
                )
            )

            .withColumn(
                "raw_payload",
                F.coalesce(
                    F.col("value").cast("string"),
                    F.lit("null")
                )
            )

            .withColumn(
                "batch_id",
                F.lit(batch_id)
            )

            .withColumn(
                "ingested_at",
                F.current_timestamp()
            )

            .select(
                "delivery_id",
                "batch_id",
                "source_file",
                "raw_payload",
                "ingested_at"
            )
        )

        bronze.createOrReplaceTempView("incoming_stream")

        try:
            batch_spark.sql(f"""
                MERGE INTO lakehouse.bronze.{table} t
                USING incoming_stream s
                ON t.delivery_id = s.delivery_id

                WHEN NOT MATCHED THEN INSERT *
            """)

        finally:
            batch_spark.catalog.dropTempView(
                "incoming_stream"
            )

    print(f"Bronze microbatch completed: {batch_id}")

query = (
    source.writeStream
    .foreachBatch(write_batch)
    .option(
        "checkpointLocation",
        str(ROOT / "checkpoints" / "retail_stream")
    )
    .outputMode("append")
    .trigger(processingTime="1 minute")
    .start()
)

try:
    query.awaitTermination()
finally:
    query.stop()
    spark.stop()