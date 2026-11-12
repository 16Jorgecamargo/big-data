import geopandas
import pandas
import pyarrow
import pyspark


def test_spark_counts_rows(spark):
    assert spark.range(10).count() == 10
