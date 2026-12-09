# execute spark sql directly from pycharm terminal
import sys
from config.spark import get_spark

spark = get_spark("InspectLakehouse")

try:
    if len(sys.argv) > 1:
        spark.sql(sys.argv[1]).show(
            100, truncate=False
        )
    else:
        for namespace in ["bronze", "silver", "gold"]:
            spark.sql(f"""
                show tables in lakehouse.{namespace}
            """).show()
finally:
    spark.stop()
