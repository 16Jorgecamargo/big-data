import argparse
import os
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

import pyarrow.dataset as ds
from dotenv import load_dotenv
from pymongo import ASCENDING, MongoClient

from mongodb.pipelines import explain
from supabase.load import REPORTS, SERVING, write_csv

ROOT = Path(__file__).resolve().parent.parent
AGGS = ["agg_usinas_mes_uf", "agg_potencia_per_capita_uf_ano", "agg_prazo_distribuidora"]
INDEXES = {
    "usinas": [[("tempo.ano", ASCENDING), ("local.uf", ASCENDING)], [("local.regiao", ASCENDING), ("geracao.classe_gd", ASCENDING)]],
    "pedidos": [[("tempo.ano", ASCENDING), ("local.uf", ASCENDING)], [("distribuidora", ASCENDING)]],
    "agg_usinas_mes_uf": [[("uf", ASCENDING), ("ano_mes", ASCENDING)]],
    "agg_potencia_per_capita_uf_ano": [[("ano", ASCENDING), ("uf", ASCENDING)]],
    "agg_prazo_distribuidora": [[("uf", ASCENDING)]],
}


def env(name):
    load_dotenv(ROOT / ".env")
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"variável {name} não definida (veja .env.example)")
    return value


def connect(env_var="MONGODB_URI"):
    client = MongoClient(env(env_var), serverSelectionTimeoutMS=20_000, appname="dw_geracao_distribuida")
    return client[env("MONGODB_DB")]


def read(serving_dir, name):
    return ds.dataset(Path(serving_dir) / name).to_table().to_pylist()


def dim_lookups(serving_dir):
    def by(name, key, fn):
        return {r[key]: fn(r) for r in read(serving_dir, name)}

    def tempo(r):
        data = datetime(r["data"].year, r["data"].month, r["data"].day) if r["data"] else None
        return {"data": data, "ano": r["ano"], "mes": r["mes"], "ano_mes": r["ano_mes"], "pos_lei": r["pos_lei_14300"]}

    return {
        "tempo": by("dim_tempo", "sk_tempo", tempo),
        "local": by("dim_municipio", "sk_municipio", lambda r: {"cod_ibge": r["cod_ibge"], "municipio": r["nome"], "uf": r["uf"], "regiao": r["regiao"]}),
        "distribuidora": by("dim_distribuidora", "sk_distribuidora", lambda r: r["sigla"]),
        "classe": by("dim_classe_consumo", "sk_classe", lambda r: {"consumo": r["classe_consumo"], "subgrupo": r["subgrupo_tarifario"]}),
        "geracao": by("dim_geracao", "sk_geracao", lambda r: {"fonte": r["fonte_geracao"], "porte": r["porte"], "classe_gd": r["classe_gd"]}),
        "modalidade": by("dim_modalidade", "sk_modalidade", lambda r: r["modalidade"]),
        "situacao": by("dim_situacao", "sk_situacao", lambda r: {"situacao": r["situacao"], "status": r["status"], "motivo": r["motivo_situacao"], "obras": r["necessidade_obras"]}),
    }


def to_documents(rows, kind, dims):
    # dimensões pequenas e sempre lidas junto com o fato: vão embutidas no documento
    d = dims
    if kind == "usinas":
        return [{
            "_id": r["id_usina"], "tempo": d["tempo"][r["sk_tempo"]], "local": d["local"][r["sk_municipio"]],
            "distribuidora": d["distribuidora"][r["sk_distribuidora"]], "classe": d["classe"][r["sk_classe"]],
            "geracao": d["geracao"][r["sk_geracao"]], "modalidade": d["modalidade"][r["sk_modalidade"]],
            "tipo_pessoa": r["tipo_pessoa"], "potencia_kw": r["potencia_kw"], "qtd_uc_recebe_credito": r["qtd_uc_recebe_credito"],
        } for r in rows]
    return [{
        "_id": r["id_pedido"], "tempo": d["tempo"][r["sk_tempo"]], "tempo_conexao": d["tempo"][r["sk_tempo_conexao"]],
        "local": d["local"][r["sk_municipio"]], "distribuidora": d["distribuidora"][r["sk_distribuidora"]],
        "geracao": d["geracao"][r["sk_geracao"]], "modalidade": d["modalidade"][r["sk_modalidade"]],
        "situacao": d["situacao"][r["sk_situacao"]], "potencia_kw": r["potencia_kw"], "dias_ate_conexao": r["dias_ate_conexao"],
        "atrasado": r["atrasado"], "dentro_da_janela": r["dentro_da_janela"],
    } for r in rows]


def load(db, serving_dir=SERVING, batch_size=10_000):
    t0 = time.perf_counter()
    dims = dim_lookups(serving_dir)
    out = []

    def insert(name, docs_iter, n):
        t = time.perf_counter()
        db.drop_collection(name)
        coll = db[name]
        for docs in docs_iter:
            coll.insert_many(docs, ordered=False)
        for keys in INDEXES.get(name, []):
            coll.create_index(keys)
        out.append({"tabela": name, "linhas": n, "tempo_s": round(time.perf_counter() - t, 2)})
        print(out[-1], flush=True)

    for kind, fact in (("usinas", "fato_usina"), ("pedidos", "fato_pedido")):
        dataset = ds.dataset(Path(serving_dir) / fact)
        insert(kind, (to_documents(b.to_pylist(), kind, dims) for b in dataset.to_batches(batch_size=batch_size)), dataset.count_rows())

    # população muda por ano e é compartilhada entre fatos: coleção própria, usada via $lookup só no per capita
    local = dims["local"]
    pop = [{"cod_ibge": local[r["sk_municipio"]]["cod_ibge"], "uf": local[r["sk_municipio"]]["uf"], "ano": r["ano"], "populacao": r["populacao"]}
           for r in read(serving_dir, "populacao_municipio_ano")]
    insert("populacao", [pop], len(pop))
    db.populacao.create_index([("cod_ibge", ASCENDING), ("ano", ASCENDING)], unique=True)
    for name in AGGS:
        rows = read(serving_dir, name)
        insert(name, [rows], len(rows))
    out.append({"tabela": "total", "linhas": sum(r["linhas"] for r in out), "tempo_s": round(time.perf_counter() - t0, 2)})
    return out


def sizes(db):
    out = []
    for name in sorted(db.list_collection_names()):
        s = db.command("collStats", name)
        out.append({"objeto": name, "documentos": s["count"], "dados_mb": round(s["size"] / 2**20, 2), "indices_mb": round(s["totalIndexSize"] / 2**20, 2),
                    "armazenamento_mb": round(s["storageSize"] / 2**20, 2)})
    s = db.command("dbStats")
    out.append({"objeto": "banco_inteiro", "documentos": s["objects"], "dados_mb": round(s["dataSize"] / 2**20, 2), "indices_mb": round(s["indexSize"] / 2**20, 2),
                "armazenamento_mb": round(s["storageSize"] / 2**20, 2)})
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--only-sizes", action="store_true")
    args = ap.parse_args(argv)
    obs = "local_stand_in" if urlsplit(env("MONGODB_URI")).hostname in ("localhost", "127.0.0.1", "mongo") else "nuvem"
    db = connect()
    if not args.only_sizes:
        rows = load(db)
        write_csv(REPORTS / "cargas.csv", [{"servico": "mongodb", **r, "observacao": obs} for r in rows], append=True)
        explain(db)
    size_rows = sizes(db)
    write_csv(REPORTS / "mongodb_tamanho.csv", [{**r, "observacao": obs} for r in size_rows])
    for r in size_rows:
        print(r)


if __name__ == "__main__":
    main()
