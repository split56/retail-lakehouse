
import argparse
from time import perf_counter

from config.spark import get_spark
from pipelines.setup_tables import setup_tables
from pipelines.ingest_bronze import ingest_batch
from pipelines.transform_silver import transform_batch
from pipelines.build_gold import build_gold
from tests.validate_pipeline import validate_silver


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "batches",
        nargs="+",
        help="Batch IDs to process"
    )

    args = parser.parse_args()

    spark = get_spark("RetailLakehousePipeline")
    start = perf_counter()

    try:

        setup_tables(spark)

        for batch_id in args.batches:

            print(f"\nProcessing: {batch_id}")

            ingest_batch(spark, batch_id)

            transform_batch(spark, batch_id)

            validate_silver(spark)

        build_gold(spark)

        elapsed = perf_counter() - start

        print(f"Pipeline completed in {elapsed:.2f}s")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
