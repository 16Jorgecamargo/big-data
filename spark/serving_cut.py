import argparse
import csv

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from spark.gold import DATALAKE
from src.tratamento import ROOT

SERVING = ROOT / "data" / "serving"
DIMS = ["dim_tempo", "dim_municipio", "dim_distribuidora", "dim_classe_consumo", "dim_geracao", "dim_modalidade", "dim_situacao"]
AGGS = ["agg_usinas_mes_uf", "agg_potencia_per_capita_uf_ano", "agg_prazo_distribuidora"]


def stratified_sample(fact, strata, id_col, fraction):
    # ordem pelo hash do id: amostra fixa entre execuções, sem depender da partição
    w = Window.partitionBy(*strata)
    ranked = fact.withColumn("_h", F.xxhash64(id_col)).withColumn("_n", F.count(F.lit(1)).over(w)) \
        .withColumn("_r", F.row_number().over(w.orderBy("_h", id_col)))
    # estrato pequeno fica com pelo menos 1 linha, senão some do recorte
    return ranked.filter(F.col("_r") <= F.greatest(F.lit(1), F.ceil(F.col("_n") * fraction))).drop("_h", "_n", "_r")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--datalake", default=DATALAKE)
    ap.add_argument("--fracao", type=float, default=0.10)
    args = ap.parse_args(argv)
    spark = SparkSession.builder.appName("serving_cut").config("spark.sql.shuffle.partitions", "32").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    gold = {n: spark.read.parquet(f"{args.datalake}/gold/{n}") for n in DIMS + AGGS + ["fato_usina", "fato_pedido", "populacao_municipio_ano"]}

    ano = gold["dim_tempo"].select("sk_tempo", "ano")
    uf = gold["dim_municipio"].select("sk_municipio", "uf")
    classe = gold["dim_geracao"].select("sk_geracao", "classe_gd")
    usinas = stratified_sample(gold["fato_usina"].join(F.broadcast(ano), "sk_tempo").join(F.broadcast(uf), "sk_municipio").join(F.broadcast(classe), "sk_geracao"),
                               ["uf", "ano", "classe_gd"], "id_usina", args.fracao)
    # pedidos estratificados por distribuidora: Q3 e o painel de prazo comparam distribuidoras
    pedidos = stratified_sample(gold["fato_pedido"].join(F.broadcast(ano), "sk_tempo").join(F.broadcast(uf), "sk_municipio"),
                                ["uf", "sk_distribuidora", "ano", "dentro_da_janela"], "id_pedido", args.fracao)
    pct = f"{args.fracao:.0%}"
    cut = {**{n: (gold[n], "completa") for n in DIMS + AGGS + ["populacao_municipio_ano"]},
           "fato_usina": (usinas.select(gold["fato_usina"].columns), f"amostra estratificada de {pct} por UF × ano de conexão × classe GD (hash do id)"),
           "fato_pedido": (pedidos.select(gold["fato_pedido"].columns), f"amostra estratificada de {pct} por UF × distribuidora × ano × janela de 2022 (hash do id)")}

    rows = []
    for name, (df, criterio) in cut.items():
        # todos os nós montam o repo em /app, então file:// funciona nos executores
        df.coalesce(1).write.mode("overwrite").parquet(f"file://{SERVING / name}")
        rows.append({"tabela": name, "linhas_gold": gold[name].count(), "linhas_recorte": spark.read.parquet(f"file://{SERVING / name}").count(), "criterio": criterio})
        print(rows[-1], flush=True)
    with open(ROOT / "reports" / "recorte_servico.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["tabela", "linhas_gold", "linhas_recorte", "criterio"])
        w.writeheader()
        w.writerows(rows)
    spark.stop()


if __name__ == "__main__":
    main()
