import argparse
from pathlib import Path

from pyspark.sql import functions as F
from config.spark import get_spark

ROOT = Path(__file__).resolve().parents[1]
LANDING = ROOT / 'data' / 'landing'

def ingest_batch(spark, batch_id):
    sources = {
        "orders": "order_events",
        "refunds": "refund_events"
    }

    for dataset, table in sources.items():
        path = LANDING / batch_id / dataset
        if not path.is_dir():
            path = LANDING / batch_id / f"{dataset}.json"

        if not path.exists():
            continue

        df = (
            spark.read.text(str(path))
            .select(
                F.input_file_name().alias("source_file"),
                F.col("value").alias("raw_payload")
            )
            .filter(F.length(F.trim("raw_payload")) > 0)
        )

        bronze = (
            df.groupBy("source_file",'raw_payload')
            .count()
            .withColumn(
                "occurrence",
                F.explode(F.sequence(F.lit(1), F.col("count")))
            )
            .withColumn("batch_id", F.lit(batch_id))
            .withColumn(
                "delivery_id",
                F.sha2(
                    F.to_json(F.struct(
                        "batch_id",
                        "source_file",
                        "raw_payload",
                        "occurrence"
                    )),
                    256
                )
            )
            .withColumn("ingested_at",F.current_timestamp())
            .select(
                "delivery_id",
                "batch_id",
                "source_file",
                "raw_payload",
                "ingested_at"
            )
        )

        bronze.createOrReplaceTempView("incoming")

        spark.sql(f"""
            merge into lakehouse.bronze.{table} t 
            using incoming s
            on t.delivery_id = s.delivery_id
            
            when not matched then insert * 
        """)

        print(f"Ingested {batch_id}/{dataset}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("batch_id")
    args = parser.parse_args()

    spark = get_spark("BronzeIngestion")

    try:
        ingest_batch(spark, args.batch_id)
    finally:
        spark.stop()