import json

import pytest
from pyspark.sql.types import StringType

from spark.silver import SCHEMAS, read_raw

PEDIDOS_HEADER = ";".join(f'"{f.name}"' for f in SCHEMAS["pedidos"].fields)


def write_bronze(tmp_path, tema, header, rows, ano=2026, name="pedidos-de-conexao-mmgd-regiao-sul.csv"):
    d = tmp_path / "bronze" / tema / f"ano={ano}"
    d.mkdir(parents=True)
    (d / name).write_text("\n".join([header, *rows]) + "\n", encoding="utf-8")
    (d / f"{name}.ingestao.json").write_text(json.dumps({"arquivo_origem": name, "data_ingestao": "2026-11-28T22:00:00+00:00"}))
    return f"file://{tmp_path}"


def pedido_row(dat_solic="2022-03-10", uf="PARANÁ"):
    vals = {f.name: "" for f in SCHEMAS["pedidos"].fields}
    vals.update(DatSolicitacao=dat_solic, NomUF=uf, NumProtocolo="P1", SigAgenteDistribuicao="COPEL", MdaPotencia="5,5")
    return ";".join(f'"{vals[f.name]}"' for f in SCHEMAS["pedidos"].fields)


def test_read_raw_explicit_schema_snake_case(spark, tmp_path):
    lake = write_bronze(tmp_path, "pedidos", PEDIDOS_HEADER, [pedido_row()])
    df = read_raw(spark, "pedidos", lake)
    r = df.first()
    assert {"num_protocolo", "_arquivo_origem", "_data_ingestao", "ano", "uf"} <= set(df.columns)
    assert all(isinstance(f.dataType, StringType) for f in df.schema.fields)
    assert (r.ano, r.uf, r._arquivo_origem) == ("2022", "PR", "pedidos-de-conexao-mmgd-regiao-sul.csv")
    assert r._data_ingestao == "2026-11-28T22:00:00+00:00"


def test_read_raw_header_drift_fails(spark, tmp_path):
    lake = write_bronze(tmp_path, "pedidos", PEDIDOS_HEADER + ';"ColunaNova"', [pedido_row() + ';"x"'])
    with pytest.raises(Exception):
        read_raw(spark, "pedidos", lake).count()


def test_read_raw_infer_same_columns(spark, tmp_path):
    lake = write_bronze(tmp_path, "pedidos", PEDIDOS_HEADER, [pedido_row()])
    assert set(read_raw(spark, "pedidos", lake, infer=True).columns) == set(read_raw(spark, "pedidos", lake).columns)


def test_window_moving_average(spark):
    from spark.silver import add_window_features
    rows = [("PR", "2024", "2024-01", 3.0), ("PR", "2024", "2024-02", 6.0), ("PR", "2024", "2024-03", 9.0)]
    df = spark.createDataFrame(rows, "uf string, ano string, ano_mes string, soma_potencia_kw double")
    out = {r.ano_mes: r for r in add_window_features(df).collect()}
    assert out["2024-01"].media_movel_3m_potencia_kw == 3.0
    assert out["2024-03"].media_movel_3m_potencia_kw == 6.0


def test_rank_by_uf(spark):
    from spark.silver import add_window_features
    rows = [("PR", "2024", "2024-01", 10.0), ("SC", "2024", "2024-01", 4.0), ("SC", "2024", "2024-02", 1.0)]
    df = spark.createDataFrame(rows, "uf string, ano string, ano_mes string, soma_potencia_kw double")
    out = {r.uf: r.rank_potencia_uf_ano for r in add_window_features(df).collect()}
    assert out == {"PR": 1, "SC": 2}


def test_monthly_sql_matches_dataframe(spark):
    from pyspark.sql import functions as F

    from spark.silver import monthly_by_uf_sql
    rows = [("PR", "2024-01", 1.0), ("PR", "2024-01", 2.0), ("SC", "2024-02", 5.0), ("SC", None, 1.0)]
    usinas = spark.createDataFrame(rows, "uf string, ano_mes string, potencia_kw double")
    got = {tuple(r) for r in monthly_by_uf_sql(spark, usinas).select("uf", "ano_mes", "qtd_usinas", "soma_potencia_kw").collect()}
    exp = {tuple(r) for r in usinas.where("ano_mes is not null").groupBy("uf", "ano_mes").agg(F.count("*"), F.sum("potencia_kw")).collect()}
    assert got == exp
