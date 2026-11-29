import time

import psycopg
from pymongo.errors import OperationFailure, PyMongoError

from mongodb import load as mongo_load
from supabase import load as pg_load


def timed(fn):
    t = time.perf_counter()
    out = fn()
    return out, (time.perf_counter() - t) * 1000


def check_postgres():
    for var in ("SUPABASE_DB_URL", "SUPABASE_DB_URL_RO"):
        try:
            conn, ms = timed(lambda: pg_load.connect(var))
        except psycopg.OperationalError as e:
            print(f"[falha] {var}: {str(e).splitlines()[0]}")
            continue
        with conn:
            _, q = timed(lambda: conn.execute("SELECT 1").fetchone())
            user = conn.execute("SELECT current_user").fetchone()[0]
            line = f"[ok] {var}: usuário {user}, conexão {ms:.0f} ms, SELECT 1 {q:.0f} ms"
            if var == "SUPABASE_DB_URL":
                db_mb = conn.execute("SELECT pg_database_size(current_database())").fetchone()[0] / 2**20
                line += f", banco {db_mb:.0f} MB"
            else:
                try:
                    conn.execute("CREATE TABLE dw._teste_escrita (x int)")
                    line += " — ERRO: o usuário do painel conseguiu escrever"
                except psycopg.errors.InsufficientPrivilege:
                    line += ", escrita bloqueada (certo)"
                except psycopg.errors.InvalidSchemaName:
                    line += ", schema dw ainda não existe (rode python -m supabase.load)"
            print(line)


def check_mongo():
    for var in ("MONGODB_URI", "MONGODB_URI_RO"):
        try:
            db = mongo_load.connect(var)
            _, ms = timed(lambda: db.command("ping"))
        except PyMongoError as e:
            print(f"[falha] {var}: {str(e)[:200]}")
            continue
        line = f"[ok] {var}: banco {db.name}, ping {ms:.0f} ms"
        s = db.command("dbStats")
        line += f", dados+índices {(s['dataSize'] + s['indexSize']) / 2**20:.0f} MB"
        if var == "MONGODB_URI_RO":
            try:
                db["_teste_escrita"].insert_one({"x": 1})
                db.drop_collection("_teste_escrita")
                line += " — ERRO: o usuário do painel conseguiu escrever"
            except OperationFailure:
                line += ", escrita bloqueada (certo)"
        print(line)


if __name__ == "__main__":
    check_postgres()
    check_mongo()
