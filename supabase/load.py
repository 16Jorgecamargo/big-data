import argparse
import csv
import os
import time
from pathlib import Path
from urllib.parse import unquote, urlsplit

import psycopg
import pyarrow.dataset as ds
from dotenv import load_dotenv
from psycopg import sql

from warehouse.queries import load_queries

ROOT = Path(__file__).resolve().parent.parent
SERVING = ROOT / "data" / "serving"
HERE = ROOT / "supabase"
REPORTS = ROOT / "reports"
# dimensões antes das fatos por causa das FKs
TABLES = ["dim_tempo", "dim_municipio", "dim_distribuidora", "dim_classe_consumo", "dim_geracao", "dim_modalidade",
          "dim_situacao", "populacao_municipio_ano", "fato_usina", "fato_pedido",
          "agg_usinas_mes_uf", "agg_potencia_per_capita_uf_ano", "agg_prazo_distribuidora"]
EXPLAINED = ["q01_conexoes_mensais", "q03_prazo_distribuidora", "q07_top_municipios_per_capita"]
DEFAULTS = {"ano_ini": None, "ano_fim": None, "uf": None}


def env(name):
    load_dotenv(ROOT / ".env")
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"variável {name} não definida (veja .env.example)")
    return value


def connect(env_var="SUPABASE_DB_URL"):
    return psycopg.connect(env(env_var), connect_timeout=20)


def is_local(url):
    return urlsplit(url).hostname in ("localhost", "127.0.0.1", "postgres")


def create_readonly_role(conn, ro_url):
    u = urlsplit(ro_url)
    # no pooler do Supabase o usuário vem como "<role>.<id do projeto>"
    role = unquote(u.username).split(".")[0]
    text = (HERE / "roles.sql").read_text(encoding="utf-8")
    stmt = sql.SQL(text).format(role=sql.Identifier(role), role_literal=sql.Literal(role), password=sql.Literal(unquote(u.password)))
    conn.execute(stmt)
    return role


def load(conn, serving_dir=SERVING, ro_url=None):
    rows = []
    t0 = time.perf_counter()
    conn.execute((HERE / "schema.sql").read_text(encoding="utf-8"))
    conn.commit()
    for name in TABLES:
        t = time.perf_counter()
        table = ds.dataset(Path(serving_dir) / name).to_table()
        cols = table.column_names
        copy_sql = sql.SQL("COPY dw.{} ({}) FROM STDIN").format(sql.Identifier(name), sql.SQL(", ").join(map(sql.Identifier, cols)))
        with conn.cursor() as cur, cur.copy(copy_sql) as cp:
            for batch in table.to_batches(50_000):
                for row in zip(*(c.to_pylist() for c in batch.columns)):
                    cp.write_row(row)
        conn.commit()
        rows.append({"tabela": name, "linhas": table.num_rows, "tempo_s": round(time.perf_counter() - t, 2)})
        print(rows[-1], flush=True)
    t = time.perf_counter()
    conn.execute((HERE / "views.sql").read_text(encoding="utf-8"))
    conn.execute("ANALYZE")
    if ro_url:
        create_readonly_role(conn, ro_url)
    conn.commit()
    rows.append({"tabela": "indices_e_views", "linhas": None, "tempo_s": round(time.perf_counter() - t, 2)})
    rows.append({"tabela": "total", "linhas": sum(r["linhas"] or 0 for r in rows), "tempo_s": round(time.perf_counter() - t0, 2)})
    return rows


def sizes(conn):
    rows = conn.execute("""
        SELECT c.relname, c.relkind, pg_total_relation_size(c.oid), pg_relation_size(c.oid)
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'dw' AND c.relkind IN ('r', 'm')
        ORDER BY 3 DESC""").fetchall()
    out = [{"objeto": r[0], "tipo": "tabela" if r[1] == "r" else "materialized view", "total_mb": round(r[2] / 2**20, 2),
            "dados_mb": round(r[3] / 2**20, 2), "indices_mb": round((r[2] - r[3]) / 2**20, 2)} for r in rows]
    db = conn.execute("SELECT pg_database_size(current_database())").fetchone()[0]
    out.append({"objeto": "banco_inteiro", "tipo": "pg_database_size", "total_mb": round(db / 2**20, 2), "dados_mb": None, "indices_mb": None})
    return out


def explain(conn, names=EXPLAINED, path=REPORTS / "supabase_explain.txt"):
    queries = load_queries(HERE / "consultas.sql")
    parts = []
    for name in names:
        plan = conn.execute("EXPLAIN (ANALYZE, BUFFERS) " + queries[name], DEFAULTS).fetchall()
        parts.append(f"-- {name}\n" + "\n".join(r[0] for r in plan))
    Path(path).write_text("\n\n".join(parts) + "\n", encoding="utf-8")


def write_csv(path, rows, append=False):
    path = Path(path)
    new = not append or not path.exists()
    with open(path, "a" if append else "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        if new:
            w.writeheader()
        w.writerows(rows)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--only-sizes", action="store_true")
    args = ap.parse_args(argv)
    url = env("SUPABASE_DB_URL")
    obs = "local_stand_in" if is_local(url) else "nuvem"
    with connect() as conn:
        if not args.only_sizes:
            ro = None if is_local(url) and not os.environ.get("SUPABASE_DB_URL_RO") else env("SUPABASE_DB_URL_RO")
            rows = load(conn, ro_url=ro)
            write_csv(REPORTS / "cargas.csv", [{"servico": "supabase", **r, "observacao": obs} for r in rows], append=True)
            explain(conn)
        size_rows = sizes(conn)
        write_csv(REPORTS / "supabase_tamanho.csv", [{**r, "observacao": obs} for r in size_rows])
        for r in size_rows:
            print(r)


if __name__ == "__main__":
    main()
