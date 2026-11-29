import argparse
import csv
import sys
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src import tratamento
from src.coleta import uf_and_year

DATALAKE = "hdfs://namenode:9000/datalake"
REPORTS = tratamento.ROOT / "reports"
# cabeçalhos exatos dos CSVs da ANEEL; se a fonte mudar o layout, a leitura quebra de propósito
HEADERS = {
    "pedidos": [
        "DatGeracaoConjuntoDados",
        "CodMunicipioIBGE",
        "DatInj",
        "DatLim",
        "DatOrcamentoConexao",
        "DatVistoria",
        "DatSolicitacao",
        "DscFonteGeracao",
        "DscModalidade",
        "DscMotivoSituacao",
        "DscNecessidadeObras",
        "MdaPotencia",
        "NumProtocolo",
        "DscSituacaoConexao",
        "DscStatusConexao",
        "DscSubgrupoTarifario",
        "DatPrzEnvio",
        "SigAgenteDistribuicao",
        "NumCPFCNPJ",
        "NomMunicipio",
        "NomUF",
    ],
    "usinas": [
        "DatGeracaoConjuntoDados",
        "AnmPeriodoReferencia",
        "NumCNPJDistribuidora",
        "SigAgente",
        "NomAgente",
        "CodClasseConsumo",
        "DscClasseConsumo",
        "CodSubGrupoTarifario",
        "DscSubGrupoTarifario",
        "CodUFibge",
        "SigUF",
        "CodRegiao",
        "NomRegiao",
        "CodMunicipioIbge",
        "NomMunicipio",
        "CodCEP",
        "SigTipoConsumidor",
        "NumCPFCNPJ",
        "CodEmpreendimento",
        "DthAtualizaCadastralEmpreend",
        "SigModalidadeEmpreendimento",
        "DscModalidadeHabilitado",
        "QtdUCRecebeCredito",
        "SigTipoGeracao",
        "DscFonteGeracao",
        "DscPorte",
        "MdaPotenciaInstaladaKW",
        "NomSubEstacao",
        "NumCoordESub",
        "NumCoordNSub",
        "NomTitularEmpreendimento",
    ],
    "usinas_tecnicas_fv": [
        "DatGeracaoConjuntoDados",
        "CodGeracaoDistribuida",
        "MdaAreaArranjo",
        "MdaPotenciaInstalada",
        "NomFabricanteModulo",
        "NomFabricanteInversor",
        "DatConexao",
        "MdaPotenciaModulos",
        "MdaPotenciaInversores",
        "QtdModulos",
        "NomModeloModulo",
        "NomModeloInversor",
    ],
}
SCHEMAS = {t: StructType([StructField(c, StringType()) for c in cols]) for t, cols in HEADERS.items()}


def check_headers(spark, tema, datalake):
    # enforceSchema só confere as primeiras N colunas; coluna nova no fim passaria calada
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(f"{datalake}/bronze/{tema}")
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    files = fs.listFiles(path, True)
    expected = ";".join(f'"{c}"' for c in HEADERS[tema])
    while files.hasNext():
        p = files.next().getPath()
        if not p.getName().endswith(".csv"):
            continue
        reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(fs.open(p), "UTF-8"))
        first = reader.readLine().lstrip("\ufeff").strip()
        reader.close()
        if first != expected:
            raise ValueError(f"{p}: cabeçalho diferente do esperado para {tema}: {first[:200]}")


def read_raw(spark, tema, datalake, infer=False):
    check_headers(spark, tema, datalake)
    reader = spark.read.option("header", True).option("sep", ";").option("encoding", "UTF-8").option("quote", '"')
    # recursiveFileLookup desliga a descoberta de partição: o ano= da pasta é o do snapshot, não o do pedido
    reader = reader.option("recursiveFileLookup", True).option("pathGlobFilter", "*.csv")
    if infer:
        reader = reader.option("inferSchema", True)
    else:
        reader = reader.schema(SCHEMAS[tema]).option("enforceSchema", False)
    df = reader.csv(f"{datalake}/bronze/{tema}")
    if infer:
        df = df.select(*[F.col(c).cast("string") for c in df.columns])
    header = df.columns
    if tema != "usinas_tecnicas_fv":
        uf, year = uf_and_year(header)
        df = df.withColumn("uf", uf)
        if tema == "pedidos":
            df = df.withColumn("ano", year)
    df = df.withColumn("_arquivo_origem", F.element_at(F.split(F.input_file_name(), "/"), -1))
    side = (
        spark.read.option("recursiveFileLookup", True).option("pathGlobFilter", "*.ingestao.json")
        .json(f"{datalake}/bronze/{tema}").select(F.col("arquivo_origem").alias("_arquivo_origem"), F.col("data_ingestao").alias("_data_ingestao"))
    )
    df = df.join(F.broadcast(side), "_arquivo_origem", "left")
    return df.toDF(*[c if c.startswith("_") else tratamento.to_snake(c) for c in df.columns])


def monthly_by_uf_sql(spark, usinas):
    usinas.createOrReplaceTempView("usinas")
    return spark.sql("""
        SELECT uf, substr(ano_mes, 1, 4) AS ano, ano_mes, count(*) AS qtd_usinas, sum(potencia_kw) AS soma_potencia_kw
        FROM usinas
        WHERE ano_mes IS NOT NULL
        GROUP BY uf, ano_mes
    """)


def add_window_features(monthly):
    by_uf = Window.partitionBy("uf").orderBy("ano_mes")
    yearly = monthly.groupBy("ano", "uf").agg(F.sum("soma_potencia_kw").alias("_pot_ano"))
    yearly = yearly.withColumn("rank_potencia_uf_ano", F.dense_rank().over(Window.partitionBy("ano").orderBy(F.desc("_pot_ano"))))
    return (
        monthly.withColumn("media_movel_3m_potencia_kw", F.avg("soma_potencia_kw").over(by_uf.rowsBetween(-2, 0)))
        .join(yearly.drop("_pot_ano"), ["ano", "uf"])
    )


def validate(spark, datalake, reference):
    rows = []
    for name, keys in (("pedidos", ["uf"]), ("usinas", ["uf"])):
        new = spark.read.parquet(f"{datalake}/silver/{name}")
        old = spark.read.parquet(f"{reference}/{name}")
        for metric, expr in (("linhas", F.count(F.lit(1))), ("soma_potencia_kw", F.sum("potencia_kw"))):
            a, b = new.agg(expr).first()[0], old.agg(expr).first()[0]
            # soma em double muda nas últimas casas conforme a ordem das partições
            ok = a == b if metric == "linhas" else abs(a - b) <= 1e-9 * max(abs(b), 1)
            rows.append({"tabela": name, "metrica": metric, "particao": "total", "valor_parte2": a, "valor_parte1": b, "diferenca": a - b, "ok": ok})
        part_new = {r[0]: r[1] for r in new.groupBy(*keys).count().collect()}
        part_old = {r[0]: r[1] for r in old.groupBy(*keys).count().collect()}
        for k in sorted(set(part_new) | set(part_old), key=str):
            a, b = part_new.get(k, 0), part_old.get(k, 0)
            rows.append({"tabela": name, "metrica": "linhas", "particao": f"uf={k}", "valor_parte2": a, "valor_parte1": b, "diferenca": a - b, "ok": a == b})
        nulls = new.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in new.columns]).first().asDict()
        for c, n in nulls.items():
            rows.append({"tabela": name, "metrica": "nulos", "particao": c, "valor_parte2": n, "valor_parte1": None, "diferenca": None, "ok": True})
    return rows


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--datalake", default=DATALAKE)
    ap.add_argument("--reference", default=f"file://{tratamento.SILVER}")
    ap.add_argument("--no-broadcast", action="store_true")
    ap.add_argument("--explain", action="store_true")
    args = ap.parse_args(argv)
    t0 = time.time()
    spark = (
        SparkSession.builder.appName("silver")
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    # sem broadcast: desliga o automático e troca a dica explícita por identidade, para o E5 medir sort-merge
    bc = F.broadcast
    if args.no_broadcast:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        bc = lambda df: df  # noqa: E731
    print(f"app_id={spark.sparkContext.applicationId}", flush=True)

    pop_all = spark.read.parquet(f"{args.datalake}/bronze/ibge/*/populacao_municipio_ano.parquet")
    pop = pop_all.select(F.col("cod_municipio").alias("pop_cod"), F.col("ano").alias("pop_ano_ref"), F.col("populacao").cast("int").alias("populacao"))
    ibge_codes = pop_all.select(F.col("cod_municipio").alias("ibge_cod")).distinct()
    log = []
    read = lambda spark, name, ufs, anos=None: read_raw(spark, name, args.datalake)  # noqa: E731
    silver = f"{args.datalake}/silver"
    no_filter = argparse.Namespace(ufs=None, anos=None)
    tratamento.process_requests(spark, no_filter, log, pop, ibge_codes, read=read, silver=silver, bc=bc)
    tratamento.process_plants(spark, no_filter, log, pop, ibge_codes, read=read, silver=silver, bc=bc)

    monthly = add_window_features(monthly_by_uf_sql(spark, spark.read.parquet(f"{silver}/usinas")))
    monthly.repartition("uf").write.mode("overwrite").partitionBy("uf").parquet(f"{silver}/usinas_mensal_uf")
    if args.explain:
        plan = monthly._jdf.queryExecution().explainString(spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))
        (REPORTS / "silver_explain.txt").write_text(plan, encoding="utf-8")

    with open(REPORTS / "log_limpeza_parte2.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=tratamento.LOG_FIELDS)
        w.writeheader()
        w.writerows(log)
    rows = validate(spark, args.datalake, args.reference)
    with open(REPORTS / "silver_validacao.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    bad = [r for r in rows if not r["ok"]]
    print(f"silver em {time.time() - t0:.0f}s; validação: {len(rows) - len(bad)} ok, {len(bad)} divergentes", flush=True)
    for r in bad[:20]:
        print("DIVERGENTE", r)
    spark.stop()
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
