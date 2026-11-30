# Cargas de trabalho dos benchmarks. Cada execução imprime uma linha "RESULT {json}" que o run.py lê.
import argparse
import json
import os
import re
import resource
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

DATALAKE = "hdfs://namenode:9000/datalake"
BENCH = f"{DATALAKE}/bench"
LOCAL_BENCH = ROOT / "data" / "bench"
FRACTIONS = [0.1, 0.25, 0.5, 1.0]
# CPF/CNPJ fica só na bronze: as cópias de benchmark não levam a coluna
DROP = ["NumCPFCNPJ"]


def emit(**result):
    print("RESULT " + json.dumps(result, default=str), flush=True)


def spark_session(name, hive=False):
    from pyspark.sql import SparkSession

    b = SparkSession.builder.appName(name).config("spark.sql.shuffle.partitions", "32") \
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
    spark = (b.enableHiveSupport() if hive else b).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def spark_metrics(spark, wall_s):
    # REST da própria UI do driver, antes de parar a sessão: não depende do history server
    sc = spark.sparkContext
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"

    def get(path):
        with urllib.request.urlopen(base + path, timeout=30) as r:
            return json.load(r)

    stages = get("/stages?status=complete")
    execs = get("/allexecutors")
    peak = sum((e.get("peakMemoryMetrics") or {}).get("JVMHeapMemory", 0) + (e.get("peakMemoryMetrics") or {}).get("JVMOffHeapMemory", 0) for e in execs)
    cpu_s = sum(s.get("executorCpuTime", 0) for s in stages) / 1e9
    return {
        "app_id": sc.applicationId,
        "memoria_mb": round(peak / 2**20, 1),
        "cpu_pct": round(cpu_s / wall_s * 100, 1) if wall_s else None,
        "shuffle_mb": round(sum(s.get("shuffleWriteBytes", 0) for s in stages) / 2**20, 2),
        "tarefas": sum(s.get("numCompleteTasks", 0) for s in stages),
        "disco_mb": round(sum(s.get("inputBytes", 0) for s in stages) / 2**20, 1),
    }


def bench_path(formato, fracao, base=BENCH):
    return f"{base}/pedidos/{formato}/fracao={fracao}"


def read_pedidos(spark, formato, fracao, infer=False, base=BENCH):
    from pyspark.sql import functions as F
    from spark.silver import SCHEMAS

    path = bench_path(formato, fracao, base)
    if formato.startswith("parquet"):
        return spark.read.parquet(path)
    reader = spark.read.option("header", True).option("sep", ";").option("quote", '"')
    if formato == "csv_gzip":
        reader = reader.option("compression", "gzip")
    if infer:
        return reader.option("inferSchema", True).csv(path)
    schema = SCHEMAS["pedidos"]
    fields = [f for f in schema.fields if f.name not in DROP]
    return reader.schema(type(schema)(fields)).csv(path).select(*[F.col(f.name) for f in fields])


def agg_spark(df):
    from pyspark.sql import functions as F

    pot = F.regexp_replace("MdaPotencia", ",", ".").cast("double")
    return df.groupBy("NomUF", F.substring("DatSolicitacao", 1, 4).alias("ano")).agg(F.count(F.lit(1)).alias("pedidos"), F.sum(pot).alias("potencia_kw"))


def cmd_prepare(args):
    from pyspark.sql import functions as F
    from spark.silver import SCHEMAS

    spark = spark_session("bench_prepare")
    # cópias de benchmark com uma réplica só: são descartáveis e o disco é do mesmo host
    spark.sparkContext._jsc.hadoopConfiguration().set("dfs.replication", "1")
    cols = [f.name for f in SCHEMAS["pedidos"].fields if f.name not in DROP]
    src = spark.read.option("header", True).option("sep", ";").option("quote", '"').option("recursiveFileLookup", True) \
        .option("pathGlobFilter", "*.csv").schema(SCHEMAS["pedidos"]).csv(f"{DATALAKE}/bronze/pedidos").select(*cols)
    timings = {}
    for f in FRACTIONS:
        part = src if f == 1.0 else src.filter(F.pmod(F.xxhash64("NumProtocolo"), F.lit(1000)) < int(f * 1000))
        t = time.perf_counter()
        part.write.mode("overwrite").option("header", True).option("sep", ";").csv(bench_path("csv", f))
        timings[f"csv_{f}"] = time.perf_counter() - t
    for formato, writer in (("csv_gzip", lambda w, p: w.option("header", True).option("sep", ";").option("compression", "gzip").csv(p)),
                            ("parquet_snappy", lambda w, p: w.option("compression", "snappy").parquet(p)),
                            ("parquet_zstd", lambda w, p: w.option("compression", "zstd").parquet(p))):
        t = time.perf_counter()
        df = read_pedidos(spark, "csv", 1.0)
        writer(df.write.mode("overwrite"), bench_path(formato, 1.0))
        timings[formato] = time.perf_counter() - t
    t = time.perf_counter()
    spark.read.parquet(f"{DATALAKE}/silver/usinas").write.mode("overwrite").parquet(f"{BENCH}/silver_usinas_plano")
    timings["silver_plano"] = time.perf_counter() - t
    # cópia local das frações em CSV para o pandas (o repo está montado em /app)
    jvm = spark.sparkContext._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(spark.sparkContext._jsc.hadoopConfiguration())
    for f in FRACTIONS:
        dst = LOCAL_BENCH / "pedidos" / "csv" / f"fracao={f}"
        dst.mkdir(parents=True, exist_ok=True)
        for st in fs.listStatus(jvm.org.apache.hadoop.fs.Path(bench_path("csv", f))):
            if st.getPath().getName().endswith(".csv"):
                fs.copyToLocalFile(False, st.getPath(), jvm.org.apache.hadoop.fs.Path(f"file://{dst / st.getPath().getName()}"), True)
    emit(**{k: round(v, 1) for k, v in timings.items()})
    spark.stop()


def cmd_agg(args):
    if args.engine == "pandas":
        return agg_pandas(args)
    spark = spark_session(f"bench_agg_{args.formato}_{args.fracao}")
    t = time.perf_counter()
    rows = agg_spark(read_pedidos(spark, args.formato, args.fracao, infer=args.infer)).collect()
    wall = time.perf_counter() - t
    emit(tempo_s=round(wall, 3), linhas_resultado=len(rows), **spark_metrics(spark, wall))
    spark.stop()


def agg_pandas(args):
    import pandas as pd
    import psutil

    # teto de memória para o pandas estourar com MemoryError em vez de derrubar a máquina
    limit = int(os.environ.get("BENCH_PANDAS_MEM_GB", "6")) * 2**30
    resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
    files = sorted((LOCAL_BENCH / "pedidos" / "csv" / f"fracao={args.fracao}").glob("*.csv"))
    proc = psutil.Process()
    cpu0 = proc.cpu_times()
    t = time.perf_counter()
    df = pd.concat([pd.read_csv(f, sep=";", usecols=["NomUF", "DatSolicitacao", "MdaPotencia"], dtype=str) for f in files], ignore_index=True)
    df["ano"] = df["DatSolicitacao"].str[:4]
    df["potencia_kw"] = pd.to_numeric(df["MdaPotencia"].str.replace(",", ".", regex=False), errors="coerce")
    out = df.groupby(["NomUF", "ano"], dropna=False).agg(pedidos=("NomUF", "size"), potencia_kw=("potencia_kw", "sum"))
    wall = time.perf_counter() - t
    cpu1 = proc.cpu_times()
    emit(tempo_s=round(wall, 3), linhas_resultado=len(out), memoria_mb=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1),
         cpu_pct=round((cpu1.user + cpu1.system - cpu0.user - cpu0.system) / wall * 100, 1), disco_mb=round(sum(f.stat().st_size for f in files) / 2**20, 1))


def cmd_join(args):
    from pyspark.sql import functions as F

    spark = spark_session(f"bench_join_{args.mode}")
    if args.mode == "sortmerge":
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    usinas = spark.read.parquet(f"{DATALAKE}/silver/usinas")
    pop = spark.read.parquet(f"{DATALAKE}/bronze/ibge/*/populacao_municipio_ano.parquet") \
        .select(F.col("cod_municipio"), F.col("ano").cast("int").alias("ano_ref"), F.col("populacao").cast("long").alias("pop_ibge"))
    pop = F.broadcast(pop) if args.mode == "broadcast" else pop
    t = time.perf_counter()
    joined = usinas.withColumn("ano_ref", F.year("dat_conexao")).join(pop, ["cod_municipio", "ano_ref"])
    rows = joined.groupBy("uf", "ano_ref").agg(F.sum("potencia_kw").alias("kw"), F.max("pop_ibge").alias("pop")).collect()
    wall = time.perf_counter() - t
    emit(tempo_s=round(wall, 3), linhas_resultado=len(rows), **spark_metrics(spark, wall))
    spark.stop()


def cmd_filter(args):
    from pyspark.sql import functions as F

    spark = spark_session(f"bench_filter_{args.layout}")
    path = f"{DATALAKE}/silver/usinas" if args.layout == "particionado" else f"{BENCH}/silver_usinas_plano"
    t = time.perf_counter()
    df = spark.read.parquet(path).filter(F.col("uf") == "PR")
    rows = df.groupBy("classe_gd").agg(F.count(F.lit(1)), F.sum("potencia_kw")).collect()
    wall = time.perf_counter() - t
    emit(tempo_s=round(wall, 3), linhas_resultado=len(rows), **spark_metrics(spark, wall))
    spark.stop()


def cmd_queries(args):
    from warehouse.queries import DEFAULTS, load_queries, render

    spark = spark_session(f"bench_consultas_{args.camada}", hive=args.camada == "gold")
    if args.camada == "silver":
        # estrela montada na hora sobre a silver (o caminho "tabelas externas sobre a silver"), sem gravar nada
        from spark.gold import build_model

        usinas = spark.read.parquet(f"{DATALAKE}/silver/usinas")
        pedidos = spark.read.parquet(f"{DATALAKE}/silver/pedidos")
        # a malha do IBGE vem da internet (geobr): usa a dimensão pronta para não medir download
        dim_mun = spark.read.parquet(f"{DATALAKE}/gold/dim_municipio")
        t = time.perf_counter()
        for name, df in build_model(spark, usinas, pedidos, DATALAKE, dim_municipio=dim_mun).items():
            df.createOrReplaceTempView(name)
        setup = time.perf_counter() - t
    for name, sql in load_queries().items():
        if args.only and name not in args.only:
            continue
        if args.camada == "silver":
            sql = re.sub(r"\bgold\.(\w+)", r"\1", sql)
        elif args.camada == "recorte":
            sql = re.sub(r"\bgold\.(\w+)", lambda m: f"parquet.`file://{ROOT / 'data' / 'serving' / m.group(1)}`", sql)
        t = time.perf_counter()
        rows = spark.sql(render(sql, DEFAULTS)).collect()
        wall = time.perf_counter() - t
        if args.camada == "silver" and name == "q01_conexoes_mensais":
            wall += setup  # a montagem das dimensões entra na primeira consulta, como entraria numa sessão real
        emit(consulta=name, tempo_s=round(wall, 3), linhas_resultado=len(rows), **spark_metrics(spark, wall))
    spark.stop()


def main(argv=None):
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("prepare")
    a = sub.add_parser("agg")
    a.add_argument("--engine", choices=["spark", "pandas"], default="spark")
    a.add_argument("--formato", default="csv")
    a.add_argument("--fracao", type=float, default=1.0)
    a.add_argument("--infer", action="store_true")
    j = sub.add_parser("join")
    j.add_argument("--mode", choices=["broadcast", "sortmerge"], required=True)
    f = sub.add_parser("filter")
    f.add_argument("--layout", choices=["particionado", "plano"], required=True)
    q = sub.add_parser("queries")
    q.add_argument("--camada", choices=["silver", "gold", "recorte"], required=True)
    q.add_argument("--only", nargs="*")
    args = ap.parse_args(argv)
    {"prepare": cmd_prepare, "agg": cmd_agg, "join": cmd_join, "filter": cmd_filter, "queries": cmd_queries}[args.cmd](args)


if __name__ == "__main__":
    main()
