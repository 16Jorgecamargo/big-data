import argparse
import functools
import csv
import sys
import time
from datetime import date, timedelta

import pandas as pd
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from src.gold import MESES, build_dim_municipio
from src.tratamento import ROOT

DATALAKE = "hdfs://namenode:9000/datalake"
NA = "não informado"
LEI_14300 = date(2023, 1, 7)
POP_YEARS = (2021, 2025)


def build_dim(df, natural_cols, key):
    spark = df.sparkSession
    vals = df.select([F.coalesce(F.col(c).cast("string"), F.lit(NA)).alias(c) for c in natural_cols]).distinct()
    # tudo "não informado" vira a linha -1, não ganha chave própria
    vals = vals.filter(~functools.reduce(lambda a, b: a & b, [F.col(c) == NA for c in natural_cols]))
    # chave pela ordem do valor natural: estável entre execuções, o painel e as cargas não mudam
    dim = vals.withColumn(key, F.row_number().over(Window.orderBy(*natural_cols)).cast("int"))
    unknown = spark.createDataFrame([tuple([NA] * len(natural_cols)) + (-1,)], dim.schema)
    return dim.select(*natural_cols, key).unionByName(unknown)


def build_dim_tempo(spark, start, end):
    rows, d = [], start
    while d <= end:
        rows.append((int(d.strftime("%Y%m%d")), d, d.year, d.month, (d.month - 1) // 3 + 1, MESES[d.month - 1], d.strftime("%Y-%m"), d >= LEI_14300))
        d += timedelta(days=1)
    rows.append((-1, None, None, None, None, NA, NA, None))
    return spark.createDataFrame(rows, "sk_tempo int, data date, ano int, mes int, trimestre int, nome_mes string, ano_mes string, pos_lei_14300 boolean")


def lookup(fact, dim, natural_cols, key, fact_cols=None):
    fact_cols = fact_cols or natural_cols
    d = dim.select(*[F.col(n).alias(f"_d{i}") for i, n in enumerate(natural_cols)], F.col(key).alias("_dk"))
    cond = [F.coalesce(F.col(f).cast("string"), F.lit(NA)) == F.col(f"_d{i}") for i, f in enumerate(fact_cols)]
    out = fact.join(F.broadcast(d), cond, "left")
    return out.withColumn(key, F.coalesce("_dk", F.lit(-1))).drop("_dk", *[f"_d{i}" for i in range(len(natural_cols))])


def sk_tempo_of(col):
    return F.coalesce(F.date_format(col, "yyyyMMdd").cast("int"), F.lit(-1))


def build_facts(usinas, pedidos, dims):
    u = usinas
    p = pedidos.filter(~F.coalesce(F.col("protocolo_ambiguo"), F.lit(False))).withColumn("porte", F.lit(None).cast("string"))
    for df_name in ("u", "p"):
        df = u if df_name == "u" else p
        df = lookup(df, dims["dim_municipio"], ["cod_ibge"], "sk_municipio", ["cod_municipio"])
        df = lookup(df, dims["dim_distribuidora"], ["sigla"], "sk_distribuidora", ["distribuidora"])
        df = lookup(df, dims["dim_geracao"], ["fonte_geracao", "porte", "classe_gd"], "sk_geracao")
        df = lookup(df, dims["dim_modalidade"], ["modalidade"], "sk_modalidade")
        if df_name == "u":
            u = lookup(df, dims["dim_classe_consumo"], ["classe_consumo", "subgrupo_tarifario"], "sk_classe")
        else:
            p = lookup(df, dims["dim_situacao"], ["situacao", "status", "motivo_situacao", "necessidade_obras"], "sk_situacao")
    fato_usina = u.select(
        F.col("cod_empreendimento").alias("id_usina"), sk_tempo_of(F.col("dat_conexao")).alias("sk_tempo"),
        "sk_municipio", "sk_distribuidora", "sk_classe", "sk_geracao", "sk_modalidade",
        F.coalesce("tipo_pessoa", F.lit("ignorado")).alias("tipo_pessoa"),
        "potencia_kw", F.col("qtd_uc_credito").cast("int").alias("qtd_uc_recebe_credito"), F.lit(1).alias("qtd_usinas"),
    )
    fato_pedido = p.select(
        F.concat_ws("|", F.coalesce("distribuidora", F.lit("ignorado")), "num_protocolo").alias("id_pedido"),
        sk_tempo_of(F.col("dat_solicitacao")).alias("sk_tempo"), sk_tempo_of(F.col("dat_conexao")).alias("sk_tempo_conexao"),
        "sk_municipio", "sk_distribuidora", "sk_geracao", "sk_modalidade", "sk_situacao",
        "potencia_kw", "dias_ate_conexao", "atrasado",
        # janela de 2022 da Parte 1: a base de pedidos só é completa nesse intervalo
        F.coalesce("dentro_da_janela", F.lit(False)).alias("dentro_da_janela"), F.lit(1).alias("qtd_pedidos"),
    )
    return fato_usina, fato_pedido


def build_aggregates(fato_usina, fato_pedido, dims, pop):
    t, m, d = dims["dim_tempo"], dims["dim_municipio"], dims["dim_distribuidora"]
    fu = fato_usina.join(t, "sk_tempo").join(m, "sk_municipio")
    mes_uf = (
        fu.filter(F.col("sk_tempo") > 0).groupBy("ano_mes", "uf", "regiao")
        .agg(F.sum("qtd_usinas").alias("qtd_usinas"), F.sum("potencia_kw").alias("potencia_kw"))
    )
    # potência acumulada até o fim de cada ano; população somada só entre municípios do mesmo ano
    years = fato_usina.sparkSession.range(POP_YEARS[0], POP_YEARS[1] + 1).select(F.col("id").cast("int").alias("ano_ref"))
    acum = (
        fu.filter(F.col("sk_tempo") > 0).join(years, F.col("ano") <= F.col("ano_ref"))
        .groupBy(F.col("ano_ref").alias("ano"), "uf").agg(F.sum("potencia_kw").alias("potencia_acumulada_kw"))
    )
    pop_uf = pop.join(m, "sk_municipio").groupBy("ano", "uf").agg(F.sum("populacao").alias("populacao"))
    # município novo (5101837, criado depois da malha de 2022) cai em uf "ignorado": taxa sem sentido, fica fora
    per_capita = acum.join(pop_uf, ["ano", "uf"]).filter(~F.col("uf").isin("ignorado", NA)).withColumn("kw_por_100k_hab", F.col("potencia_acumulada_kw") / F.col("populacao") * 100_000)
    prazo = (
        fato_pedido.filter("dentro_da_janela").join(m, "sk_municipio").join(d, "sk_distribuidora").groupBy("uf", "sigla")
        .agg(
            F.sum("qtd_pedidos").alias("qtd_pedidos"),
            F.percentile("dias_ate_conexao", 0.5).alias("mediana_dias"),
            F.avg(F.col("atrasado").cast("double")).alias("taxa_atraso"),
        )
    )
    return {"agg_usinas_mes_uf": mes_uf, "agg_potencia_per_capita_uf_ano": per_capita, "agg_prazo_distribuidora": prazo}


def write_gold(spark, tables, datalake):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS gold LOCATION '{datalake}/gold/_warehouse'")
    for name, df in tables.items():
        path = f"{datalake}/gold/{name}"
        df.write.mode("overwrite").parquet(path)
        spark.sql(f"DROP TABLE IF EXISTS gold.{name}")
        spark.sql(f"CREATE TABLE gold.{name} USING parquet LOCATION '{path}'")


def build_dim_municipio_sk(spark, used_codes):
    geo = build_dim_municipio().rename(columns={"cod_municipio": "cod_ibge"})
    # código que aparece nos fatos mas não está na malha do IBGE vira município "desconhecido" (como na Parte 1)
    extra = [{"cod_ibge": c, "nome": "desconhecido", "uf": "ignorado", "regiao": "ignorado"} for c in sorted(set(used_codes) - set(geo["cod_ibge"]) - {"ignorado", None})]
    dim = pd.concat([geo, pd.DataFrame(extra)], ignore_index=True).sort_values("cod_ibge", ignore_index=True)
    dim["sk_municipio"] = range(1, len(dim) + 1)
    dim = pd.concat([dim, pd.DataFrame([{"cod_ibge": NA, "nome": NA, "uf": NA, "regiao": NA, "sk_municipio": -1}])], ignore_index=True)
    return spark.createDataFrame(dim.astype(object).where(dim.notna(), None),
                                 "cod_ibge string, nome string, uf string, regiao string, lat double, lon double, sk_municipio int")


def build_model(spark, usinas, pedidos, datalake, dim_municipio=None):
    bounds = usinas.select(F.col("dat_conexao").alias("d")).union(pedidos.select("dat_solicitacao")).union(pedidos.select("dat_conexao")) \
        .agg(F.min("d"), F.max("d")).first()
    used = {r[0] for df in (usinas, pedidos) for r in df.select("cod_municipio").distinct().collect()}
    geracao_cols = ["fonte_geracao", "porte", "classe_gd"]
    dims = {
        "dim_tempo": build_dim_tempo(spark, bounds[0], bounds[1]),
        "dim_municipio": dim_municipio if dim_municipio is not None else build_dim_municipio_sk(spark, used),
        "dim_distribuidora": build_dim(usinas.select(F.col("distribuidora").alias("sigla")).union(pedidos.select("distribuidora")), ["sigla"], "sk_distribuidora"),
        "dim_classe_consumo": build_dim(usinas, ["classe_consumo", "subgrupo_tarifario"], "sk_classe"),
        "dim_geracao": build_dim(usinas.select(*geracao_cols).unionByName(pedidos.select("fonte_geracao", F.lit(None).cast("string").alias("porte"), "classe_gd")), geracao_cols, "sk_geracao"),
        "dim_modalidade": build_dim(usinas.select("modalidade").union(pedidos.select("modalidade")), ["modalidade"], "sk_modalidade"),
        "dim_situacao": build_dim(pedidos, ["situacao", "status", "motivo_situacao", "necessidade_obras"], "sk_situacao"),
    }
    dims = {k: v.cache() for k, v in dims.items()}
    fato_usina, fato_pedido = build_facts(usinas, pedidos, dims)
    pop_raw = spark.read.parquet(f"{datalake}/bronze/ibge/*/populacao_municipio_ano.parquet")
    pop = (
        pop_raw.join(dims["dim_municipio"].select(F.col("cod_ibge").alias("cod_municipio"), "sk_municipio"), "cod_municipio")
        .select("sk_municipio", F.col("ano").cast("int").alias("ano"), F.col("populacao").cast("int").alias("populacao"))
    )
    return {**dims, "fato_usina": fato_usina, "fato_pedido": fato_pedido, "populacao_municipio_ano": pop}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--datalake", default=DATALAKE)
    args = ap.parse_args(argv)
    t0 = time.time()
    spark = (
        SparkSession.builder.appName("gold").enableHiveSupport()
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    print(f"app_id={spark.sparkContext.applicationId}", flush=True)
    usinas = spark.read.parquet(f"{args.datalake}/silver/usinas").cache()
    pedidos = spark.read.parquet(f"{args.datalake}/silver/pedidos").cache()

    tables = build_model(spark, usinas, pedidos, args.datalake)
    dims = {k: v for k, v in tables.items() if k.startswith("dim_")}
    write_gold(spark, tables, args.datalake)
    g = {n: spark.table(f"gold.{n}") for n in tables}
    write_gold(spark, build_aggregates(g["fato_usina"], g["fato_pedido"], {k: g[k] for k in dims}, g["populacao_municipio_ano"]), args.datalake)

    exp_ped = pedidos.filter(~F.coalesce(F.col("protocolo_ambiguo"), F.lit(False)))
    rows = []
    for name, fact, ref in (("fato_usina", g["fato_usina"], usinas), ("fato_pedido", g["fato_pedido"], exp_ped)):
        a = fact.agg(F.count(F.lit(1)), F.sum("potencia_kw")).first()
        b = ref.agg(F.count(F.lit(1)), F.sum("potencia_kw")).first()
        orphans = sum(fact.join(g[d], k, "left_anti").count() for d, k in (
            ("dim_tempo", "sk_tempo"), ("dim_municipio", "sk_municipio"), ("dim_distribuidora", "sk_distribuidora"),
            ("dim_geracao", "sk_geracao"), ("dim_modalidade", "sk_modalidade")))
        ok = a[0] == b[0] and abs(a[1] - b[1]) <= 1e-9 * abs(b[1]) and orphans == 0
        rows.append({"tabela": name, "linhas": a[0], "linhas_silver": b[0], "soma_potencia_kw": a[1], "soma_silver": b[1], "chaves_orfas": orphans, "ok": ok})
    for name in spark.catalog.listTables("gold"):
        if name.name not in ("fato_usina", "fato_pedido"):
            rows.append({"tabela": name.name, "linhas": spark.table(f"gold.{name.name}").count(), "ok": True})
    with open(ROOT / "reports" / "gold_validacao.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["tabela", "linhas", "linhas_silver", "soma_potencia_kw", "soma_silver", "chaves_orfas", "ok"])
        w.writeheader()
        w.writerows(rows)
    bad = [r for r in rows if not r["ok"]]
    print(f"gold em {time.time() - t0:.0f}s; tabelas: {[r['tabela'] for r in rows]}; divergentes: {bad}", flush=True)
    spark.stop()
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
