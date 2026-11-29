import argparse
import math
import sys
from decimal import Decimal
from pathlib import Path

import pandas as pd

from mongodb import load as mongo_load
from mongodb.pipelines import DEFAULTS, PIPELINES, run
from supabase import load as pg_load
from warehouse.queries import load_queries

ROOT = Path(__file__).resolve().parent.parent
SPARK_RESULTS = ROOT / "data" / "results" / "spark_recorte"


def normalize(df):
    df = df.rename(columns=str.lower).copy()
    for c in df.columns:
        # Decimal do numeric do Postgres e int/float misturados viram float para comparar com tolerância
        if df[c].map(lambda v: isinstance(v, (Decimal, float))).any():
            df[c] = df[c].map(lambda v: None if v is None or (isinstance(v, float) and math.isnan(v)) else float(v))
    return df


def compare(a, b, rel_tol=1e-6):
    a, b = normalize(a), normalize(b)
    if sorted(a.columns) != sorted(b.columns):
        return False, f"colunas diferentes: {sorted(a.columns)} x {sorted(b.columns)}"
    if len(a) != len(b):
        return False, f"linhas: {len(a)} x {len(b)}"
    cols = list(a.columns)
    floats = [c for c in cols if a[c].map(lambda v: isinstance(v, float)).any() or b[c].map(lambda v: isinstance(v, float)).any()]
    # ordena pelas chaves (colunas não numéricas) primeiro: ruído de ponto flutuante não muda a ordem
    keys = [c for c in cols if c not in floats] + floats
    a = a.sort_values(keys, key=lambda s: s.map(lambda v: (v is None, str(v) if v is not None else ""))).reset_index(drop=True)
    b = b[cols].sort_values(keys, key=lambda s: s.map(lambda v: (v is None, str(v) if v is not None else ""))).reset_index(drop=True)
    for c in cols:
        for i, (x, y) in enumerate(zip(a[c], b[c])):
            x = None if x is None or (isinstance(x, float) and math.isnan(x)) else x
            y = None if y is None or (isinstance(y, float) and math.isnan(y)) else y
            if x is None or y is None:
                ok = x is None and y is None
            elif c in floats:
                ok = math.isclose(float(x), float(y), rel_tol=rel_tol, abs_tol=1e-9)
            else:
                ok = x == y
            if not ok:
                return False, f"{c} linha {i}: {x!r} x {y!r}"
    return True, "ok"


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.parse_args(argv)
    queries = load_queries(ROOT / "supabase" / "consultas.sql")
    db = mongo_load.connect()
    rows = []
    with pg_load.connect() as conn:
        for name, sql in queries.items():
            spark = pd.read_parquet(SPARK_RESULTS / f"{name}.parquet")
            cur = conn.execute(sql, DEFAULTS)
            pg = pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description], dtype=object)
            mongo = pd.DataFrame(run(db, name), dtype=object)
            ok_pg, why_pg = compare(spark.astype(object).where(spark.notna(), None), pg)
            ok_mg, why_mg = compare(spark.astype(object).where(spark.notna(), None), mongo)
            rows.append({"consulta": name, "linhas_spark": len(spark), "spark_x_postgres": "ok" if ok_pg else "diverge",
                         "spark_x_mongo": "ok" if ok_mg else "diverge", "detalhe": "; ".join(w for w in (why_pg, why_mg) if w != "ok")})
            print(rows[-1], flush=True)
    obs = "local_stand_in" if pg_load.is_local(pg_load.env("SUPABASE_DB_URL")) else "nuvem"
    pg_load.write_csv(ROOT / "reports" / "validacao_servicos.csv", [{**r, "observacao": obs} for r in rows])
    if any(r["detalhe"] for r in rows):
        sys.exit(1)


if __name__ == "__main__":
    main()
