from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("yarn_smoke").getOrCreate()
print(f"SMOKE_OK {spark.range(1000).count()}")
spark.stop()
