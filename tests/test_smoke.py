import geopandas
import pandas
import pyarrow
import pyspark


def test_spark_conta_linhas(spark):
    assert spark.range(10).count() == 10
