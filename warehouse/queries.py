import argparse
import csv
import re
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SQL_FILE = ROOT / "warehouse" / "queries.sql"
RESULTS = ROOT / "data" / "results"
DEFAULTS = {"ano_ini": None, "ano_fim": None, "uf": None}


def load_queries(path=SQL_FILE):
    blocks = re.split(r"^-- name: (\w+)\s*$", Path(path).read_text(encoding="utf-8"), flags=re.M)
    return {name: body.strip().rstrip(";") for name, body in zip(blocks[1::2], blocks[2::2])}


def literal(v):
    if v is None:
        return "NULL"
    if isinstance(v, (int, float)):
        return str(v)
    return "'" + str(v).replace("'", "''") + "'"


def render(sql, params):
    return re.sub(r":(\w+)\b", lambda m: literal(params[m.group(1)]) if m.group(1) in params else m.group(0), sql)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", action="store_true")
    ap.add_argument("--out", default="spark", help="subpasta de data/results")
    ap.add_argument("--serving", action="store_true", help="roda sobre o recorte de data/serving em vez da gold inteira")
    args = ap.parse_args(argv)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("queries").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    out = RESULTS / args.out
    out.mkdir(parents=True, exist_ok=True)
    rows = []
    for name, sql in load_queries().items():
        t0 = time.perf_counter()
        if args.serving:
            # mesmo SQL, só troca a tabela do catálogo pelo Parquet do recorte
            sql = re.sub(r"\bgold\.(\w+)", lambda m: f"parquet.`file://{ROOT / 'data' / 'serving' / m.group(1)}`", sql)
        df = spark.sql(render(sql, DEFAULTS)).toPandas()
        dt = time.perf_counter() - t0
        df.to_parquet(out / f"{name}.parquet", index=False)
        rows.append({"consulta": name, "linhas": len(df), "tempo_s": round(dt, 3)})
        print(rows[-1], flush=True)
    with open(ROOT / "reports" / f"consultas_{args.out}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["consulta", "linhas", "tempo_s"])
        w.writeheader()
        w.writerows(rows)
    spark.stop()


if __name__ == "__main__":
    main()
