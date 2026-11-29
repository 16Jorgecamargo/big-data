import pytest
from dotenv import dotenv_values
from pymongo import MongoClient
from pymongo.errors import PyMongoError

from mongodb.load import connect, dim_lookups, load, to_documents
from mongodb.pipelines import PIPELINES, explain, run
from warehouse.queries import load_queries

ENV = dotenv_values(".env")


@pytest.fixture
def db():
    client = MongoClient(f"mongodb://root:{ENV.get('MONGO_ROOT_PASSWORD') or 'troque_aqui'}@localhost:27018/?authSource=admin", serverSelectionTimeoutMS=2000)
    try:
        client.admin.command("ping")
    except PyMongoError:
        pytest.skip("mongo local fora do ar (docker compose up -d mongo)")
    # banco separado para não apagar a carga local
    yield client["dw_test"]
    client.drop_database("dw_test")


def test_to_documents_embeds_dims(serving_dir):
    dims = dim_lookups(serving_dir)
    row = {"id_usina": "GD.PR.1", "sk_tempo": 20240105, "sk_municipio": 1, "sk_distribuidora": 1, "sk_classe": 1, "sk_geracao": 1,
           "sk_modalidade": 1, "tipo_pessoa": "PF", "potencia_kw": 5.5, "qtd_uc_recebe_credito": 1, "qtd_usinas": 1}
    doc = to_documents([row], "usinas", dims)[0]
    assert doc["_id"] == "GD.PR.1"
    assert doc["local"]["uf"] == "PR" and doc["tempo"]["ano"] == 2024 and doc["geracao"]["classe_gd"] == "micro"
    assert "sk_municipio" not in doc


def test_pipelines_cover_all_queries():
    assert PIPELINES.keys() == load_queries().keys()


def test_connect_missing_env():
    with pytest.raises(SystemExit, match="variável VAR_QUE_NAO_EXISTE não definida"):
        connect("VAR_QUE_NAO_EXISTE")


@pytest.mark.db
def test_load_is_idempotent(db, serving_dir):
    for _ in range(2):
        load(db, serving_dir)
    assert (db.usinas.count_documents({}), db.pedidos.count_documents({}), db.populacao.count_documents({})) == (1, 1, 2)


@pytest.mark.db
def test_all_pipelines_run(db, serving_dir):
    load(db, serving_dir)
    assert run(db, "q01_conexoes_mensais") == [{"ano_mes": "2024-01", "pos_lei_14300": True, "qtd_usinas": 1, "potencia_kw": 5.5}]
    assert run(db, "q03_prazo_distribuidora", {"uf": "PR"}) == []
    for name in PIPELINES:
        run(db, name, {"ano_ini": None, "ano_fim": None, "uf": "PR"})


@pytest.mark.db
def test_explain_uses_index(db, serving_dir, tmp_path):
    load(db, serving_dir)
    parts = explain(db, ["q01_conexoes_mensais"], tmp_path / "explain.txt")
    assert "IXSCAN" in parts[0]
