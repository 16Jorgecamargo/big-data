from datetime import date

from pyspark.sql import functions as F

from src.tratamento import (
    dedup_requests,
    log_step,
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
    values = ["5,4", "1.234,5", "", "abc", ",55", ",00"]
    assert run(spark, values, parse_decimal) == [5.4, 1234.5, None, None, 0.55, 0.0]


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


def test_dedup_requests_one_row_per_protocol(spark):
    cols = "sig_agente_distribuicao string, num_protocolo string, dat_prz_envio string, dat_inj string, dat_vistoria string, dat_orcamento_conexao string, dsc_status_conexao string"
    df = spark.createDataFrame(
        [
            ("Cemig-D", "100", "2023-03-20", None, None, None, "Pedidos em Estoque"),
            ("Cemig-D", "100", "2023-04-20", None, "2022-05-01", None, "Pedidos em Estoque"),
            ("Cemig-D", "100", "2023-05-20", "2022-06-01", "2022-05-01", "2022-04-01", "Pedidos Conectados"),
            ("Cemig-D", "2,02E+13", "2023-05-20", None, None, None, "Pedidos em Estoque"),
            ("Cemig-D", "2,02E+13", "2023-05-20", None, None, None, "Pedidos Negados"),
            ("RGE", "100", "2023-03-20", None, None, None, "Pedidos em Estoque"),
        ],
        cols,
    )
    out = {r["num_protocolo"] + r["sig_agente_distribuicao"]: r for r in dedup_requests(df).collect()}
    assert len(out) == 3
    assert out["100Cemig-D"]["dsc_status_conexao"] == "Pedidos Conectados"
    assert out["100Cemig-D"]["protocolo_ambiguo"] is False
    assert out["100RGE"]["dat_prz_envio"] == "2023-03-20"
    assert out["2,02E+13Cemig-D"]["protocolo_ambiguo"] is True


def test_log_counts():
    log = []
    log_step(log, "p", "d", "j", 10, 7)
    log_step(log, "p", "d", "j", 10, 10, affected=4)
    assert log[0]["linhas_afetadas"] == log[0]["linhas_antes"] - log[0]["linhas_depois"] == 3
    assert log[1]["linhas_afetadas"] == 4 and log[1]["linhas_antes"] == log[1]["linhas_depois"]
