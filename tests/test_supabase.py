import psycopg
import pytest
from dotenv import dotenv_values

from supabase.load import connect, load
from warehouse.queries import load_queries

ENV = dotenv_values(".env")
TEST_DB = "gd_test"


def local_url(db, user=None, password=None):
    return f"postgresql://{user or ENV.get('PG_USER')}:{password or ENV.get('PG_PASSWORD')}@localhost:{ENV.get('PG_PORT', '5434').split()[0]}/{db}"


@pytest.fixture
def conn():
    # banco separado: o teste derruba o schema dw e não pode apagar a carga local
    try:
        with psycopg.connect(local_url(ENV.get("PG_DB")), autocommit=True, connect_timeout=3) as admin:
            if not admin.execute("SELECT 1 FROM pg_database WHERE datname = %s", (TEST_DB,)).fetchone():
                admin.execute(f"CREATE DATABASE {TEST_DB}")
    except psycopg.OperationalError:
        pytest.skip("postgres local fora do ar (docker compose up -d postgres)")
    with psycopg.connect(local_url(TEST_DB)) as c:
        yield c


def test_connect_missing_env():
    with pytest.raises(SystemExit, match="variável VAR_QUE_NAO_EXISTE não definida"):
        connect("VAR_QUE_NAO_EXISTE")


def test_consultas_same_names_as_spark():
    assert load_queries("supabase/consultas.sql").keys() == load_queries().keys()


@pytest.mark.db
def test_load_is_idempotent(conn, serving_dir):
    counts = []
    for _ in range(2):
        load(conn, serving_dir)
        counts.append([conn.execute(f"SELECT count(*) FROM dw.{t}").fetchone()[0] for t in ("fato_usina", "fato_pedido", "dim_tempo", "mv_usinas_mes_uf")])
    assert counts[0] == counts[1] == [1, 1, 3, 1]


@pytest.mark.db
def test_readonly_role_cannot_write(conn, serving_dir):
    load(conn, serving_dir, ro_url=local_url(TEST_DB, "painel_teste", "senha_teste"))
    with psycopg.connect(local_url(TEST_DB, "painel_teste", "senha_teste")) as ro:
        assert ro.execute("SELECT count(*) FROM dw.fato_usina").fetchone()[0] == 1
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            ro.execute("INSERT INTO dw.dim_modalidade VALUES (99, 'x')")


@pytest.mark.db
def test_all_queries_run(conn, serving_dir):
    load(conn, serving_dir)
    for name, sql in load_queries("supabase/consultas.sql").items():
        conn.execute(sql, {"ano_ini": None, "ano_fim": None, "uf": "PR"}).fetchall()
