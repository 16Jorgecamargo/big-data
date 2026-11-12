import argparse
import time
from pathlib import Path

import geopandas as gpd
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.tratamento import REGIAO_BY_UF_CODE

ROOT = Path(__file__).resolve().parent.parent
BRONZE = ROOT / "data" / "bronze"
SILVER = ROOT / "data" / "silver"
GOLD = ROOT / "data" / "gold"
MESES = ["Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho",
         "Julho", "Agosto", "Setembro", "Outubro", "Novembro", "Dezembro"]


def id_tempo_of(date_col):
    return F.coalesce(F.date_format(date_col, "yyyyMM").cast("int"), F.lit(-1))


def build_fato_pedidos(df):
    ambiguo = F.coalesce(F.col("protocolo_ambiguo"), F.lit(False))
    return (
        df.filter(~ambiguo & F.col("dat_solicitacao").isNotNull())
        .groupBy(
            id_tempo_of(F.col("dat_solicitacao")).alias("id_tempo"),
            "cod_municipio",
            F.coalesce("distribuidora", F.lit("ignorado")).alias("distribuidora"),
            "situacao", "modalidade", "classe_gd", "dentro_da_janela",
        )
        .agg(
            F.count(F.lit(1)).alias("qtd_pedidos"),
            F.sum("potencia_kw").alias("soma_potencia_kw"),
            F.count(F.when(F.col("atrasado"), 1)).alias("qtd_atrasados"),
            F.sum("dias_ate_conexao").alias("soma_dias_ate_conexao"),
            F.count("dias_ate_conexao").alias("qtd_com_dias"),
        )
    )


def build_fato_usinas(df):
    return df.groupBy(
        id_tempo_of(F.col("dat_conexao")).alias("id_tempo"),
        "cod_municipio",
        F.coalesce("distribuidora", F.lit("ignorado")).alias("distribuidora"),
        "classe_consumo", "modalidade", "fonte_geracao", "porte",
    ).agg(
        F.count(F.lit(1)).alias("qtd_usinas"),
        F.sum("potencia_kw").alias("soma_potencia_kw"),
        F.sum("qtd_uc_credito").alias("qtd_uc_credito"),
    )


def build_dim_tempo(min_ym, max_ym):
    spark = SparkSession.getActiveSession()
    months = pd.period_range(min_ym, max_ym, freq="M")
    rows = [(p.year * 100 + p.month, p.year, p.month, p.quarter, MESES[p.month - 1], p.strftime("%Y-%m") >= "2023-01")
            for p in months]
    return spark.createDataFrame(rows, "id_tempo int, ano int, mes int, trimestre int, nome_mes string, pos_lei_14300 boolean")


def build_dim_municipio():
    geo = gpd.read_file(BRONZE / "geo" / "municipio.gpkg")
    # centroide em CRS métrico (equal-area); no CRS geográfico ele sai distorcido
    centers = gpd.GeoSeries(geo.geometry.to_crs("EPSG:6933").centroid, crs="EPSG:6933").to_crs("EPSG:4674")
    dim = pd.DataFrame({
        "cod_municipio": geo["code_muni"].astype(str),
        "nome": geo["name_muni"],
        "uf": geo["abbrev_state"],
        "regiao": geo["code_muni"].astype(str).str[0].map(REGIAO_BY_UF_CODE).fillna("ignorado"),
        "lat": centers.y,
        "lon": centers.x,
    })
    return dim


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sem-postgres", action="store_true", help="sem efeito por enquanto (carga no Postgres vem depois)")
    ap.parse_args()
    t0 = time.time()
    spark = (
        SparkSession.builder.master("local[*]")
        .config("spark.driver.memory", "6g")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    ped = spark.read.parquet(str(SILVER / "pedidos"))
    usi = spark.read.parquet(str(SILVER / "usinas"))

    fp = build_fato_pedidos(ped).cache()
    fu = build_fato_usinas(usi).cache()
    print(f"pedidos sem dat_solicitacao descartados: {ped.filter(F.col('dat_solicitacao').isNull()).count()}")
    print(f"usinas sem dat_conexao (id_tempo=-1): {usi.filter(F.col('dat_conexao').isNull()).count()}")

    dists = sorted({r[0] for f in (fp, fu) for r in f.select("distribuidora").distinct().collect()})
    dim_dist = spark.createDataFrame([(i + 1, s) for i, s in enumerate(dists)], "id_distribuidora int, sigla string")
    fp = fp.join(F.broadcast(dim_dist), fp.distribuidora == dim_dist.sigla).drop("distribuidora", "sigla")
    fu = fu.join(F.broadcast(dim_dist), fu.distribuidora == dim_dist.sigla).drop("distribuidora", "sigla")

    bounds = fp.select("id_tempo").union(fu.select("id_tempo")).filter("id_tempo > 0").agg(F.min("id_tempo"), F.max("id_tempo")).first()
    ym = lambda v: f"{v // 100}-{v % 100:02d}"
    sem_data = spark.createDataFrame([(-1, None, None, None, "sem data", None)], build_dim_tempo("2000-01", "2000-01").schema)
    dim_tempo = build_dim_tempo(ym(bounds[0]), ym(bounds[1])).union(sem_data)

    dim_mun = build_dim_municipio()
    used = {r[0] for f in (fp, fu) for r in f.select("cod_municipio").distinct().collect()}
    missing = sorted(c for c in used - set(dim_mun["cod_municipio"]) - {"ignorado"} if c is not None)
    print(f"cod_municipio dos fatos fora da dim_municipio: {len(missing)} {missing[:10]}")
    extra = [{"cod_municipio": c, "nome": "desconhecido", "uf": "ignorado", "regiao": "ignorado", "lat": None, "lon": None} for c in missing]
    extra.append({"cod_municipio": "ignorado", "nome": "ignorado", "uf": "ignorado", "regiao": "ignorado", "lat": None, "lon": None})
    dim_mun = pd.concat([dim_mun, pd.DataFrame(extra)], ignore_index=True)
    dim_mun_sp = spark.createDataFrame(dim_mun.astype(object).where(dim_mun.notna(), None), "cod_municipio string, nome string, uf string, regiao string, lat double, lon double")

    pop = spark.read.parquet(str(BRONZE / "ibge" / "populacao_municipio_ano.parquet")).select("cod_municipio", "ano", "populacao", "fonte")

    tables = {
        "dim_tempo": dim_tempo, "dim_municipio": dim_mun_sp, "dim_distribuidora": dim_dist,
        "fato_pedidos_mensal": fp, "fato_usinas_mensal": fu, "populacao_municipio_ano": pop,
    }
    (GOLD / "csv").mkdir(parents=True, exist_ok=True)
    counts = {}
    for name, df in tables.items():
        df.write.mode("overwrite").parquet(str(GOLD / name))
        df.toPandas().to_csv(GOLD / "csv" / f"{name}.csv", sep=";", encoding="utf-8", index=False)
        counts[name] = spark.read.parquet(str(GOLD / name)).count()
    print(counts)

    # validações lendo o gold já gravado
    g = {n: spark.read.parquet(str(GOLD / n)) for n in tables}
    exp_ped = ped.filter(~F.coalesce("protocolo_ambiguo", F.lit(False)) & F.col("dat_solicitacao").isNotNull()).agg(F.count(F.lit(1)), F.sum("potencia_kw")).first()
    got_ped = g["fato_pedidos_mensal"].agg(F.sum("qtd_pedidos"), F.sum("soma_potencia_kw")).first()
    exp_usi = usi.agg(F.count(F.lit(1)), F.sum("potencia_kw")).first()
    got_usi = g["fato_usinas_mensal"].agg(F.sum("qtd_usinas"), F.sum("soma_potencia_kw")).first()
    assert got_ped[0] == exp_ped[0], (got_ped[0], exp_ped[0])
    assert got_usi[0] == exp_usi[0], (got_usi[0], exp_usi[0])
    assert abs(got_ped[1] - exp_ped[1]) <= 1e-6 * abs(exp_ped[1]), (got_ped[1], exp_ped[1])
    assert abs(got_usi[1] - exp_usi[1]) <= 1e-6 * abs(exp_usi[1]), (got_usi[1], exp_usi[1])
    for f in ("fato_pedidos_mensal", "fato_usinas_mensal"):
        assert g[f].join(g["dim_municipio"], "cod_municipio", "left_anti").count() == 0, f"{f}: cod_municipio órfão"
        assert g[f].join(g["dim_distribuidora"], "id_distribuidora", "left_anti").count() == 0, f"{f}: id_distribuidora órfão"
        assert g[f].join(g["dim_tempo"], "id_tempo", "left_anti").count() == 0, f"{f}: id_tempo órfão"
    print(f"validações OK; pedidos {got_ped[0]} / usinas {got_usi[0]}; tempo {time.time() - t0:.0f}s")
    spark.stop()


if __name__ == "__main__":
    main()
