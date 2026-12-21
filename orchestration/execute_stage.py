import argparse

from config.spark import get_spark

from pipelines.setup_tables import setup_tables
from pipelines.ingest_bronze import ingest_batch
from pipelines.transform_silver import transform_batch
from pipelines.build_gold import build_gold
from quality.run_checks import validate_layer

from orchestration.batch_ledger import (
    initialize,
    start_stage,
    finish_stage
)

def execute_stage(stage, batch_id):

    initialize()
    start_stage(batch_id, stage)

    spark = None

    try:

        spark = get_spark(f"Lakehouse-{stage}")

        if stage == "setup":
            setup_tables(spark)

        elif stage == "bronze":
            ingest_batch(spark, batch_id)

        elif stage == "silver":
            transform_batch(spark, batch_id)


        elif stage in [
            "quality_bronze",
            "quality_silver",
            "quality_gold"
        ]:

            layer = stage.removeprefix("quality_")
            validate_layer(spark, layer, batch_id)

        elif stage == "gold":
            build_gold(spark)

        finish_stage(batch_id, stage, True)

        print(f"SUCCESS: {batch_id}/{stage}")

    except Exception as exc:

        finish_stage(
            batch_id, stage,
            False, str(exc)
        )

        raise

    finally:
        if spark is not None:
            spark.stop()

if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "stage",
        choices=[
            "setup",
            "bronze",
            "quality_bronze",
            "silver",
            "quality_silver",
            "gold",
            "quality_gold"
        ]
    )

    parser.add_argument("batch_id")

    args = parser.parse_args()

    execute_stage(args.stage, args.batch_id)