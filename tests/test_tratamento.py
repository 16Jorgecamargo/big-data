from datetime import date

from pyspark.sql import functions as F

from src.tratamento import (
    REGIAO_BY_UF_CODE,
    days_between,
    parse_date,
    parse_decimal,
    person_type,
    to_snake,
)

MAX_DATE = "2023-01-07"


def run(spark, values, fn):
    df = spark.createDataFrame([(v,) for v in values], "v string")
    return [row[0] for row in df.select(fn(F.col("v"))).collect()]


def test_to_snake():
    assert to_snake("DatSolicitacao") == "dat_solicitacao"
    assert to_snake("MdaPotenciaInstaladaKW") == "mda_potencia_instalada_kw"
    assert to_snake("DatConexãoOk") == "dat_conexao_ok"


def test_parse_date_accepts_iso_and_br(spark):
    assert run(spark, ["2022-03-01", "01/03/2022"], lambda c: parse_date(c, MAX_DATE)) == [
        date(2022, 3, 1),
        date(2022, 3, 1),
    ]


def test_parse_date_nulls_out_of_range_empty_and_garbage(spark):
    values = ["1900-01-01", "0222-05-01", "9999-01-01", "2024-01-01", "", "não é data"]
    assert run(spark, values, lambda c: parse_date(c, MAX_DATE)) == [None] * len(values)


def test_parse_decimal(spark):
    values = ["5,4", "1.234,5", "", "abc"]
    assert run(spark, values, parse_decimal) == [5.4, 1234.5, None, None]


def test_days_between(spark):
    df = spark.createDataFrame(
        [("2022-03-01", "2022-03-10"), ("2022-03-10", "2022-03-01"), (None, "2022-03-01")],
        "start string, end string",
    )
    result = df.select(
        days_between(F.to_date("start"), F.to_date("end")).alias("dias")
    ).collect()
    assert [row.dias for row in result] == [9, None, None]


def test_person_type(spark):
    values = ["12345678909", "12.345.678/0001-95", "***.123.456-**", "99999999999", "123"]
    assert run(spark, values, person_type) == ["PF", "PJ", "PF", "ignorado", "ignorado"]


def test_regiao_by_uf_code():
    assert REGIAO_BY_UF_CODE["3"] == "Sudeste"
    assert len(REGIAO_BY_UF_CODE) == 5
