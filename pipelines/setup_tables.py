from config.spark import get_spark

spark = get_spark("setup_lakehouse")

for namespace in ["bronze","silver","gold"]:
    spark.sql(f"""
        create namespace if not exists 
        lakehouse.{namespace}
    """)

spark.sql("show namespaces in lakehouse").show()

spark.stop()