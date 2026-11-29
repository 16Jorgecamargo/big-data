import json
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
NA = "não informado"
EXCLUDED = ["ignorado", NA]
LEI_14300 = datetime(2023, 1, 7)


# SUM do SQL dá NULL quando o grupo só tem NULL; o $sum do Mongo daria 0
POT_SUM = {"potencia_kw": {"$sum": "$potencia_kw"}, "_n_pot": {"$sum": {"$cond": [{"$eq": [{"$type": "$potencia_kw"}, "double"]}, 1, 0]}}}
POT_NULL_IF_EMPTY = {"$set": {"potencia_kw": {"$cond": [{"$gt": ["$_n_pot", 0]}, "$potencia_kw", None]}}}


def years(p, default_ini, default_fim=2025):
    return {"tempo.ano": {"$gte": p.get("ano_ini") or default_ini, "$lte": p.get("ano_fim") or default_fim}}


def uf(p):
    return {"local.uf": p["uf"]} if p.get("uf") else {}


def median(values):
    # percentile_cont(0.5) exato, igual ao SQL; o $median do Mongo é aproximado
    s = {"$sortArray": {"input": values, "sortBy": 1}}
    pos = {"$multiply": [0.5, {"$subtract": [{"$size": s}, 1]}]}
    lo, hi = {"$arrayElemAt": [s, {"$floor": pos}]}, {"$arrayElemAt": [s, {"$ceil": pos}]}
    return {"$add": [lo, {"$multiply": [{"$subtract": [hi, lo]}, {"$subtract": [pos, {"$floor": pos}]}]}]}


def share(partition, value, sort):
    return {"$setWindowFields": {"partitionBy": partition, "sortBy": sort, "output": {"_total": {"$sum": value, "window": {"documents": ["unbounded", "unbounded"]}}}}}


def q01(p):
    return [
        {"$match": {**years(p, 2021), **uf(p)}},
        {"$group": {"_id": "$tempo.ano_mes", "qtd_usinas": {"$sum": 1}, **POT_SUM, "min_data": {"$min": "$tempo.data"}}},
        POT_NULL_IF_EMPTY,
        {"$project": {"_id": 0, "ano_mes": "$_id", "pos_lei_14300": {"$gte": ["$min_data", LEI_14300]}, "qtd_usinas": 1, "potencia_kw": 1}},
        {"$sort": {"ano_mes": 1}},
    ]


def q02(p):
    fim = p.get("ano_fim") or 2025
    uf_filter = {"$in": [p["uf"]], "$nin": EXCLUDED} if p.get("uf") else {"$nin": EXCLUDED}
    return [
        {"$match": {"tempo.ano": {"$lte": fim}, "local.uf": uf_filter}},
        {"$group": {"_id": "$local.uf", **POT_SUM}},
        POT_NULL_IF_EMPTY,
        {"$lookup": {"from": "populacao", "let": {"uf": "$_id"}, "as": "pop", "pipeline": [
            {"$match": {"$expr": {"$and": [{"$eq": ["$uf", "$$uf"]}, {"$eq": ["$ano", fim]}]}}},
            {"$group": {"_id": None, "populacao": {"$sum": "$populacao"}}},
        ]}},
        {"$unwind": "$pop"},
        {"$project": {"_id": 0, "uf": "$_id", "potencia_kw": 1, "populacao": "$pop.populacao",
                      "kw_por_100k_hab": {"$multiply": [{"$divide": ["$potencia_kw", "$pop.populacao"]}, 100000]}}},
        {"$sort": {"kw_por_100k_hab": -1, "uf": 1}},
    ]


def q03(p):
    return [
        {"$match": {"dias_ate_conexao": {"$ne": None}, "dentro_da_janela": True, **uf(p)}},
        {"$group": {"_id": "$distribuidora", "qtd_pedidos": {"$sum": 1}, "dias": {"$push": "$dias_ate_conexao"},
                    "taxa_atraso": {"$avg": {"$switch": {"branches": [{"case": {"$eq": ["$atrasado", True]}, "then": 1.0},
                                                                      {"case": {"$eq": ["$atrasado", False]}, "then": 0.0}], "default": None}}}}},
        {"$match": {"qtd_pedidos": {"$gte": 1000}}},
        {"$project": {"_id": 0, "sigla": "$_id", "qtd_pedidos": 1, "mediana_dias": median("$dias"), "taxa_atraso": 1}},
        {"$sort": {"mediana_dias": -1, "sigla": 1}},
    ]


def q04(p):
    return [
        {"$match": {"situacao.motivo": {"$ne": NA}, "local.regiao": {"$nin": EXCLUDED}, "dentro_da_janela": True, **uf(p)}},
        {"$group": {"_id": {"regiao": "$local.regiao", "motivo": "$situacao.motivo"}, "qtd": {"$sum": 1}}},
        # $documentNumber só aceita um campo no sortBy; o desempate por motivo pede ordenar e numerar à mão
        {"$group": {"_id": "$_id.regiao", "itens": {"$push": {"motivo": "$_id.motivo", "qtd": "$qtd"}}, "total": {"$sum": "$qtd"}}},
        {"$set": {"itens": {"$sortArray": {"input": "$itens", "sortBy": {"qtd": -1, "motivo": 1}}}}},
        {"$unwind": {"path": "$itens", "includeArrayIndex": "i"}},
        {"$match": {"i": {"$lt": 3}}},
        {"$project": {"_id": 0, "regiao": "$_id", "posicao": {"$add": ["$i", 1]}, "motivo_situacao": "$itens.motivo", "qtd": "$itens.qtd",
                      "participacao": {"$divide": ["$itens.qtd", "$total"]}}},
        {"$sort": {"regiao": 1, "posicao": 1}},
    ]


def q05(p):
    return [
        {"$match": {"potencia_kw": {"$ne": None}, "local.regiao": {"$nin": EXCLUDED}, **years(p, 2021), **uf(p)}},
        {"$group": {"_id": {"regiao": "$local.regiao", "classe": "$classe.consumo"}, "qtd_usinas": {"$sum": 1}, "pot": {"$push": "$potencia_kw"}}},
        {"$project": {"_id": 0, "regiao": "$_id.regiao", "classe_consumo": "$_id.classe", "qtd_usinas": 1, "potencia_mediana_kw": median("$pot")}},
        {"$sort": {"regiao": 1, "qtd_usinas": -1, "classe_consumo": 1}},
    ]


def q06(p):
    uf_filter = {"$in": [p["uf"]], "$nin": EXCLUDED} if p.get("uf") else {"$nin": EXCLUDED}
    return [
        {"$match": {**years(p, 2015), "local.uf": uf_filter}},
        {"$group": {"_id": {"uf": "$local.uf", "ano": "$tempo.ano"}, "qtd_usinas": {"$sum": 1}, **POT_SUM}},
        POT_NULL_IF_EMPTY,
        {"$setWindowFields": {"partitionBy": "$_id.uf", "sortBy": {"_id.ano": 1}, "output": {"_prev": {"$shift": {"output": "$potencia_kw", "by": -1}}}}},
        {"$project": {"_id": 0, "uf": "$_id.uf", "ano": "$_id.ano", "qtd_usinas": 1, "potencia_kw": 1,
                      "crescimento": {"$cond": [{"$eq": ["$_prev", None]}, None, {"$subtract": [{"$divide": ["$potencia_kw", "$_prev"]}, 1]}]}}},
        {"$sort": {"uf": 1, "ano": 1}},
    ]


def q07(p):
    fim = p.get("ano_fim") or 2025
    return [
        {"$match": {"tempo.ano": {"$lte": fim}}},
        {"$group": {"_id": "$local.cod_ibge", "nome": {"$first": "$local.municipio"}, "uf": {"$first": "$local.uf"}, **POT_SUM}},
        POT_NULL_IF_EMPTY,
        *([{"$match": {"uf": p["uf"]}}] if p.get("uf") else []),
        {"$lookup": {"from": "populacao", "let": {"cod": "$_id"}, "as": "pop", "pipeline": [
            {"$match": {"$expr": {"$and": [{"$eq": ["$cod_ibge", "$$cod"]}, {"$eq": ["$ano", fim]}]}}}]}},
        {"$unwind": "$pop"},
        {"$match": {"pop.populacao": {"$gt": 20000}}},
        {"$project": {"_id": 0, "nome": 1, "uf": 1, "populacao": "$pop.populacao", "potencia_kw": 1,
                      "kw_por_100k_hab": {"$multiply": [{"$divide": ["$potencia_kw", "$pop.populacao"]}, 100000]}}},
        {"$sort": {"kw_por_100k_hab": -1, "nome": 1, "uf": 1}},
        {"$limit": 20},
    ]


def q08(p):
    return [
        {"$match": {**years(p, 2015), **uf(p)}},
        {"$group": {"_id": {"ano": "$tempo.ano", "modalidade": "$modalidade"}, "qtd_usinas": {"$sum": 1}}},
        share("$_id.ano", "$qtd_usinas", {"_id.modalidade": 1}),
        {"$project": {"_id": 0, "ano": "$_id.ano", "modalidade": "$_id.modalidade", "qtd_usinas": 1, "participacao": {"$divide": ["$qtd_usinas", "$_total"]}}},
        {"$sort": {"ano": 1, "modalidade": 1}},
    ]


def q09(p):
    return [
        {"$match": {"local.regiao": {"$nin": EXCLUDED}, **years(p, 2021), **uf(p)}},
        {"$group": {"_id": {"regiao": "$local.regiao", "fonte": "$geracao.fonte", "classe_gd": "$geracao.classe_gd"},
                    "qtd_usinas": {"$sum": 1}, **POT_SUM}},
        POT_NULL_IF_EMPTY,
        {"$project": {"_id": 0, "regiao": "$_id.regiao", "fonte_geracao": "$_id.fonte", "classe_gd": "$_id.classe_gd", "qtd_usinas": 1, "potencia_kw": 1}},
        {"$sort": {"regiao": 1, "fonte_geracao": 1, "classe_gd": 1}},
    ]


def q10(p):
    uf_filter = {"$in": [p["uf"]], "$nin": EXCLUDED} if p.get("uf") else {"$nin": EXCLUDED}
    return [
        {"$match": {**years(p, 2021), "local.uf": uf_filter}},
        {"$group": {"_id": {"uf": "$local.uf", "tipo_pessoa": "$tipo_pessoa"}, "qtd_usinas": {"$sum": 1}, **POT_SUM}},
        POT_NULL_IF_EMPTY,
        share("$_id.uf", "$qtd_usinas", {"_id.tipo_pessoa": 1}),
        {"$project": {"_id": 0, "uf": "$_id.uf", "tipo_pessoa": "$_id.tipo_pessoa", "qtd_usinas": 1, "potencia_kw": 1,
                      "participacao": {"$divide": ["$qtd_usinas", "$_total"]}}},
        {"$sort": {"uf": 1, "tipo_pessoa": 1}},
    ]


# nome da consulta -> (coleção, pipeline a partir dos parâmetros); nomes iguais aos de warehouse/queries.sql
PIPELINES = {
    "q01_conexoes_mensais": ("usinas", q01),
    "q02_potencia_per_capita_uf": ("usinas", q02),
    "q03_prazo_distribuidora": ("pedidos", q03),
    "q04_motivos_regiao": ("pedidos", q04),
    "q05_perfil_classe_regiao": ("usinas", q05),
    "q06_crescimento_anual_uf": ("usinas", q06),
    "q07_top_municipios_per_capita": ("usinas", q07),
    "q08_participacao_modalidade_ano": ("usinas", q08),
    "q09_porte_fonte_regiao": ("usinas", q09),
    "q10_tipo_pessoa_uf": ("usinas", q10),
}
DEFAULTS = {"ano_ini": None, "ano_fim": None, "uf": None}


def run(db, name, params=DEFAULTS):
    coll, fn = PIPELINES[name]
    return list(db[coll].aggregate(fn(params), allowDiskUse=True))


def explain(db, names=("q01_conexoes_mensais", "q06_crescimento_anual_uf"), path=ROOT / "reports" / "mongodb_explain.txt"):
    parts = []
    for name in names:
        coll, fn = PIPELINES[name]
        plan = db.command({"explain": {"aggregate": coll, "pipeline": fn(DEFAULTS), "cursor": {}}, "verbosity": "executionStats"})
        parts.append(f"-- {name}\n" + json.dumps(plan, default=str, indent=1, ensure_ascii=False))
    Path(path).write_text("\n\n".join(parts) + "\n", encoding="utf-8")
    return parts
