# configure spark

import os
from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]

#stores iceberg data and metadata under data/warehouse
WAREHOUSE = Path(
    os.environ.get(
        "LAKEHOUSE_WAREHOUSE",
        str(ROOT / "data" / "warehouse")
    )
).resolve()

WAREHOUSE.mkdir(parents=True, exist_ok=True)

def get_spark(app_name = "retail_lakehouse", kafka = False):
    packages = [
        "org.apache.iceberg:"
        "iceberg-spark-runtime-3.5_2.12:1.10.1"
    ]

    if kafka:
        packages.append(
            "org.apache.spark:"
            "spark-sql-kafka-0-10_2.12:3.5.8"
        )

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[2]") # limits local parallelism to 2 worker threads
        .config("spark.driver.memory", "2g") # controls the initial JVM heap allocation
        .config("spark.sql.shuffle.partitions", "8") # avoid excessive small tasks for local workloads
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.jars.packages",
            ",".join(packages)
        )
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions."
            "IcebergSparkSessionExtensions"
        )
        .config(
            "spark.sql.catalog.lakehouse",
            "org.apache.iceberg.spark.SparkCatalog"
        )
        # enables additional iceberg sql operations
        .config(
            "spark.sql.catalog.lakehouse.type",
            "hadoop"
        ) # sufficient for initial local, single-writer implementation
        .config(
            "spark.sql.catalog.lakehouse.warehouse",
            WAREHOUSE.as_uri()
        ) # defines table storage location
        .config(
            "spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled",
            "false"
        ) # disables an optimization that Spark uses to identify affected files during row-level operations such as MERGE
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark