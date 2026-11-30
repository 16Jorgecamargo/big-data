import json
import os
import sys
import time
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg
import streamlit as st
from pymongo import MongoClient

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from mongodb.pipelines import median  # noqa: E402  mesma mediana exata das 10 consultas

REGIOES = {
    "Norte": ["AC", "AM", "AP", "PA", "RO", "RR", "TO"],
    "Nordeste": ["AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"],
    "Centro-Oeste": ["DF", "GO", "MS", "MT"],
    "Sudeste": ["ES", "MG", "RJ", "SP"],
    "Sul": ["PR", "RS", "SC"],
}
TODAS_UFS = sorted(u for ufs in REGIOES.values() for u in ufs)
# paleta categórica acessível (validada para daltonismo), sempre na mesma ordem
CORES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
FONTE = "Fonte: ANEEL (SISGD e pedidos de conexão MMGD) e IBGE, camada Gold do projeto."
FONTE_AMOSTRA = FONTE + " Amostra estratificada de 10% das usinas e pedidos: contagens e somas ficam em ~1/10 do total."
st.set_page_config(page_title="Geração distribuída no Brasil", page_icon="☀️", layout="wide")
px.defaults.color_discrete_sequence = CORES
px.defaults.template = "plotly_white"


def secret(name):
    # no Community Cloud vem de st.secrets; rodando local, cai no .env
    try:
        return st.secrets[name]
    except Exception:
        try:
            from dotenv import load_dotenv
            load_dotenv(ROOT / ".env")
        except ImportError:
            pass
        return os.environ[name]


@st.cache_resource
def pg():
    return psycopg.connect(secret("SUPABASE_DB_URL_RO"), autocommit=True, connect_timeout=20)


@st.cache_resource
def mongo():
    return MongoClient(secret("MONGODB_URI_RO"), serverSelectionTimeoutMS=20_000)[secret("MONGODB_DB")]


def ano_mes_range(p):
    return f"{p['ano_ini']}-01", f"{p['ano_fim']}-12"


def classe_match(p, campo="geracao.classe_gd"):
    return {campo: p["classe"]} if p["classe"] else {}


# Cada consulta do painel: SQL do Supabase e pipeline do Mongo, com os mesmos filtros aplicados no banco.
# p = {ano_ini, ano_fim, ufs (lista), classe (None = todas)}
QUERIES = {
    "serie_mensal": (
        """SELECT ano_mes, SUM(qtd_usinas)::bigint AS qtd_usinas, SUM(potencia_kw)::float8 AS potencia_kw
           FROM dw.agg_usinas_mes_uf
           WHERE ano_mes BETWEEN %(mes_ini)s AND %(mes_fim)s AND uf = ANY(%(ufs)s)
           GROUP BY ano_mes ORDER BY ano_mes""",
        lambda p: ("agg_usinas_mes_uf", [
            {"$match": {"ano_mes": {"$gte": ano_mes_range(p)[0], "$lte": ano_mes_range(p)[1]}, "uf": {"$in": p["ufs"]}}},
            {"$group": {"_id": "$ano_mes", "qtd_usinas": {"$sum": "$qtd_usinas"}, "potencia_kw": {"$sum": "$potencia_kw"}}},
            {"$project": {"_id": 0, "ano_mes": "$_id", "qtd_usinas": 1, "potencia_kw": 1}},
            {"$sort": {"ano_mes": 1}},
        ]),
    ),
    "per_capita_uf": (
        """SELECT uf, potencia_acumulada_kw::float8 AS potencia_kw, populacao, kw_por_100k_hab
           FROM dw.agg_potencia_per_capita_uf_ano
           WHERE ano = %(ano_pop)s AND uf = ANY(%(ufs)s) ORDER BY uf""",
        lambda p: ("agg_potencia_per_capita_uf_ano", [
            {"$match": {"ano": p["ano_pop"], "uf": {"$in": p["ufs"]}}},
            {"$project": {"_id": 0, "uf": 1, "potencia_kw": "$potencia_acumulada_kw", "populacao": 1, "kw_por_100k_hab": 1}},
            {"$sort": {"uf": 1}},
        ]),
    ),
    "prazo_distribuidora": (
        """SELECT uf, sigla, qtd_pedidos, mediana_dias, taxa_atraso
           FROM dw.agg_prazo_distribuidora
           WHERE uf = ANY(%(ufs)s) AND qtd_pedidos >= 1000 AND mediana_dias IS NOT NULL
           ORDER BY mediana_dias DESC, uf, sigla""",
        lambda p: ("agg_prazo_distribuidora", [
            {"$match": {"uf": {"$in": p["ufs"]}, "qtd_pedidos": {"$gte": 1000}, "mediana_dias": {"$ne": None}}},
            {"$project": {"_id": 0, "uf": 1, "sigla": 1, "qtd_pedidos": 1, "mediana_dias": 1, "taxa_atraso": 1}},
            {"$sort": {"mediana_dias": -1, "uf": 1, "sigla": 1}},
        ]),
    ),
    "modalidade_ano": (
        """SELECT t.ano::int AS ano, mo.modalidade, COUNT(*) AS qtd_usinas
           FROM dw.fato_usina f
           JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
           JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
           JOIN dw.dim_geracao g ON g.sk_geracao = f.sk_geracao
           JOIN dw.dim_modalidade mo ON mo.sk_modalidade = f.sk_modalidade
           WHERE t.ano BETWEEN %(ano_ini)s AND %(ano_fim)s AND m.uf = ANY(%(ufs)s)
             AND (%(classe)s::text IS NULL OR g.classe_gd = %(classe)s::text)
           GROUP BY t.ano, mo.modalidade ORDER BY ano, mo.modalidade""",
        lambda p: ("usinas", [
            {"$match": {"tempo.ano": {"$gte": p["ano_ini"], "$lte": p["ano_fim"]}, "local.uf": {"$in": p["ufs"]}, **classe_match(p)}},
            {"$group": {"_id": {"ano": "$tempo.ano", "modalidade": "$modalidade"}, "qtd_usinas": {"$sum": 1}}},
            {"$project": {"_id": 0, "ano": "$_id.ano", "modalidade": "$_id.modalidade", "qtd_usinas": 1}},
            {"$sort": {"ano": 1, "modalidade": 1}},
        ]),
    ),
    "fonte_regiao": (
        """SELECT m.regiao, g.fonte_geracao, COUNT(*) AS qtd_usinas, SUM(f.potencia_kw)::float8 AS potencia_kw
           FROM dw.fato_usina f
           JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
           JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
           JOIN dw.dim_geracao g ON g.sk_geracao = f.sk_geracao
           WHERE t.ano BETWEEN %(ano_ini)s AND %(ano_fim)s AND m.uf = ANY(%(ufs)s)
             AND (%(classe)s::text IS NULL OR g.classe_gd = %(classe)s::text)
           GROUP BY m.regiao, g.fonte_geracao ORDER BY m.regiao, g.fonte_geracao""",
        lambda p: ("usinas", [
            {"$match": {"tempo.ano": {"$gte": p["ano_ini"], "$lte": p["ano_fim"]}, "local.uf": {"$in": p["ufs"]}, **classe_match(p)}},
            {"$group": {"_id": {"regiao": "$local.regiao", "fonte": "$geracao.fonte"}, "qtd_usinas": {"$sum": 1}, "potencia_kw": {"$sum": "$potencia_kw"}}},
            {"$project": {"_id": 0, "regiao": "$_id.regiao", "fonte_geracao": "$_id.fonte", "qtd_usinas": 1, "potencia_kw": 1}},
            {"$sort": {"regiao": 1, "fonte_geracao": 1}},
        ]),
    ),
    "porte_classe_consumo": (
        """SELECT c.classe_consumo, COUNT(*) AS qtd_usinas,
                  PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.potencia_kw) AS potencia_mediana_kw
           FROM dw.fato_usina f
           JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
           JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
           JOIN dw.dim_geracao g ON g.sk_geracao = f.sk_geracao
           JOIN dw.dim_classe_consumo c ON c.sk_classe = f.sk_classe
           WHERE f.potencia_kw IS NOT NULL AND t.ano BETWEEN %(ano_ini)s AND %(ano_fim)s AND m.uf = ANY(%(ufs)s)
             AND (%(classe)s::text IS NULL OR g.classe_gd = %(classe)s::text)
           GROUP BY c.classe_consumo ORDER BY qtd_usinas DESC, c.classe_consumo""",
        lambda p: ("usinas", [
            {"$match": {"potencia_kw": {"$ne": None}, "tempo.ano": {"$gte": p["ano_ini"], "$lte": p["ano_fim"]},
                        "local.uf": {"$in": p["ufs"]}, **classe_match(p)}},
            {"$group": {"_id": "$classe.consumo", "qtd_usinas": {"$sum": 1}, "pot": {"$push": "$potencia_kw"}}},
            {"$project": {"_id": 0, "classe_consumo": "$_id", "qtd_usinas": 1, "potencia_mediana_kw": median("$pot")}},
            {"$sort": {"qtd_usinas": -1, "classe_consumo": 1}},
        ]),
    ),
    "atraso_uf": (
        """SELECT m.uf, COUNT(*) FILTER (WHERE f.atrasado IS NOT NULL) AS pedidos_com_prazo,
                  COUNT(*) FILTER (WHERE f.atrasado) AS pedidos_atrasados
           FROM dw.fato_pedido f
           JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
           JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
           JOIN dw.dim_geracao g ON g.sk_geracao = f.sk_geracao
           WHERE f.dentro_da_janela AND t.ano BETWEEN %(ano_ini)s AND %(ano_fim)s AND m.uf = ANY(%(ufs)s)
             AND (%(classe)s::text IS NULL OR g.classe_gd = %(classe)s::text)
           GROUP BY m.uf ORDER BY m.uf""",
        lambda p: ("pedidos", [
            {"$match": {"dentro_da_janela": True, "tempo.ano": {"$gte": p["ano_ini"], "$lte": p["ano_fim"]},
                        "local.uf": {"$in": p["ufs"]}, **classe_match(p)}},
            {"$group": {"_id": "$local.uf",
                        "pedidos_com_prazo": {"$sum": {"$cond": [{"$in": ["$atrasado", [True, False]]}, 1, 0]}},
                        "pedidos_atrasados": {"$sum": {"$cond": [{"$eq": ["$atrasado", True]}, 1, 0]}}}},
            {"$project": {"_id": 0, "uf": "$_id", "pedidos_com_prazo": 1, "pedidos_atrasados": 1}},
            {"$sort": {"uf": 1}},
        ]),
    ),
    "motivos": (
        """SELECT s.motivo_situacao, COUNT(*) AS qtd_pedidos
           FROM dw.fato_pedido f
           JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
           JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
           JOIN dw.dim_geracao g ON g.sk_geracao = f.sk_geracao
           JOIN dw.dim_situacao s ON s.sk_situacao = f.sk_situacao
           WHERE s.motivo_situacao <> 'não informado' AND f.dentro_da_janela
             AND t.ano BETWEEN %(ano_ini)s AND %(ano_fim)s AND m.uf = ANY(%(ufs)s)
             AND (%(classe)s::text IS NULL OR g.classe_gd = %(classe)s::text)
           GROUP BY s.motivo_situacao ORDER BY qtd_pedidos DESC, s.motivo_situacao LIMIT 10""",
        lambda p: ("pedidos", [
            {"$match": {"situacao.motivo": {"$ne": "não informado"}, "dentro_da_janela": True,
                        "tempo.ano": {"$gte": p["ano_ini"], "$lte": p["ano_fim"]}, "local.uf": {"$in": p["ufs"]}, **classe_match(p)}},
            {"$group": {"_id": "$situacao.motivo", "qtd_pedidos": {"$sum": 1}}},
            {"$project": {"_id": 0, "motivo_situacao": "$_id", "qtd_pedidos": 1}},
            {"$sort": {"qtd_pedidos": -1, "motivo_situacao": 1}},
            {"$limit": 10},
        ]),
    ),
}


@st.cache_data(ttl=3600, show_spinner=False)
def fetch(fonte, name, params_json):
    p = json.loads(params_json)
    p["mes_ini"], p["mes_fim"] = ano_mes_range(p)
    t0 = time.perf_counter()
    if fonte == "Supabase":
        try:
            cur = pg().execute(QUERIES[name][0], p)
        except psycopg.OperationalError:
            # pooler derruba conexão parada; refaz uma vez
            pg.clear()
            cur = pg().execute(QUERIES[name][0], p)
        df = pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])
    else:
        coll, pipeline = QUERIES[name][1](p)
        df = pd.DataFrame(list(mongo()[coll].aggregate(pipeline, allowDiskUse=True)))
    return df, (time.perf_counter() - t0) * 1000


def query(name, p):
    fonte = st.session_state.fonte
    t0 = time.perf_counter()
    df, ms = fetch(fonte, name, json.dumps(p, sort_keys=True))
    em_cache = (time.perf_counter() - t0) * 1000 < ms / 2
    st.session_state.tempos.append({"consulta": name, "fonte": fonte, "tempo_ms": round(ms), "cache": "sim" if em_cache else "não"})
    return df


def rodape(texto=FONTE):
    st.caption(texto)


def mostrar_tempos():
    tempos = pd.DataFrame(st.session_state.tempos)
    if tempos.empty:
        return
    with st.expander(f"Tempo de resposta das consultas desta página ({st.session_state.fonte})", expanded=False):
        st.dataframe(tempos, hide_index=True, width="stretch",
                     column_config={"tempo_ms": st.column_config.NumberColumn("tempo (ms)", help="Medido na execução que foi ao banco"),
                                    "cache": st.column_config.TextColumn("veio do cache (ttl 1 h)")})


def sidebar():
    st.sidebar.title("Filtros")
    st.sidebar.radio("Fonte de dados", ["Supabase", "MongoDB Atlas"], key="fonte",
                     help="Mesmas consultas nos dois bancos; os números devem ser iguais.")
    ano_ini, ano_fim = st.sidebar.slider("Período (ano de conexão / do pedido)", 2012, 2026, (2015, 2025))
    regioes = st.sidebar.multiselect("Região", list(REGIOES), placeholder="Todas")
    opcoes = sorted(u for r in (regioes or REGIOES) for u in REGIOES[r])
    ufs = st.sidebar.multiselect("UF", opcoes, placeholder="Todas da região")
    classe = st.sidebar.radio("Classe de geração distribuída", ["Todas", "micro", "mini"], horizontal=True,
                              help="Micro: até 75 kW. Mini: acima de 75 kW. Vale para as consultas sobre usinas e pedidos (amostra).")
    st.sidebar.caption("Os filtros entram no WHERE / $match de cada consulta; nada é filtrado depois de trazer os dados.")
    st.session_state.tempos = []
    return {"ano_ini": ano_ini, "ano_fim": ano_fim, "ufs": ufs or opcoes, "classe": None if classe == "Todas" else classe,
            # o agregado per capita só existe de 2021 a 2025
            "ano_pop": min(max(ano_fim, 2021), 2025)}


def fmt(n, casas=0):
    return f"{n:,.{casas}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def visao_geral():
    p = st.session_state.params
    serie = query("serie_mensal", p)
    pc = query("per_capita_uf", p)
    atraso = query("atraso_uf", p)
    st.title("A geração distribuída cresceu rápido e se concentra em poucas UFs")
    st.caption(f"{p['ano_ini']}–{p['ano_fim']} · {len(p['ufs'])} UF(s) · fonte: {st.session_state.fonte}")
    if serie.empty:
        st.info("Nenhuma usina para os filtros escolhidos.")
        return
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Usinas conectadas", fmt(serie.qtd_usinas.sum()))
    c2.metric("Potência conectada", f"{fmt(serie.potencia_kw.sum() / 1000, 0)} MW")
    if not pc.empty:
        c3.metric(f"kW por 100 mil hab. ({p['ano_pop']})", fmt(pc.potencia_kw.sum() / pc.populacao.sum() * 100_000, 0),
                  help="Potência acumulada até o ano ÷ população estimada do IBGE")
    if not atraso.empty and atraso.pedidos_com_prazo.sum():
        c4.metric("Pedidos conectados com atraso", f"{fmt(atraso.pedidos_atrasados.sum() / atraso.pedidos_com_prazo.sum() * 100, 1)}%",
                  help="Pedidos da janela de 2022 com prazo conhecido (amostra de 10%); filtro de classe aplicado")

    serie["mes"] = pd.to_datetime(serie.ano_mes)
    pico = serie.loc[serie.qtd_usinas.idxmax()]
    fig = px.bar(serie, x="mes", y="qtd_usinas", labels={"mes": "Mês de conexão", "qtd_usinas": "Usinas conectadas no mês"})
    fig.add_vline(x=pd.Timestamp("2023-01-07").timestamp() * 1000, line_dash="dot", line_color="#666666",
                  annotation_text="Lei 14.300 (7/1/2023)", annotation_position="top left")
    fig.update_layout(title=f"Pico em {pico.mes:%m/%Y}, com {fmt(pico.qtd_usinas)} usinas conectadas em um mês", height=420, bargap=0.1)
    st.plotly_chart(fig, width="stretch")
    rodape("Fonte: ANEEL (SISGD), agregado mensal completo da camada Gold. O filtro de classe não se aplica a este agregado.")
    mostrar_tempos()


def analises():
    p = st.session_state.params
    pc = query("per_capita_uf", p)
    atraso = query("atraso_uf", p)
    mod = query("modalidade_ano", p)
    fonte = query("fonte_regiao", p)
    porte = query("porte_classe_consumo", p)
    prazo = query("prazo_distribuidora", p)
    motivos = query("motivos", p)
    geo = json.loads((Path(__file__).parent / "uf.geojson").read_text(encoding="utf-8"))
    st.title("Análises")

    col1, col2 = st.columns(2)
    with col1:
        if not pc.empty:
            top = pc.sort_values("kw_por_100k_hab", ascending=False).iloc[0]
            fig = px.choropleth(pc, geojson=geo, locations="uf", featureidkey="properties.uf", color="kw_por_100k_hab",
                                color_continuous_scale="Blues", labels={"kw_por_100k_hab": "kW / 100 mil hab."},
                                hover_data={"potencia_kw": ":,.0f", "populacao": ":,"})
            fig.update_geos(fitbounds="locations", visible=False)
            fig.update_layout(title=f"{top.uf} lidera em potência per capita ({fmt(top.kw_por_100k_hab)} kW/100 mil hab., {p['ano_pop']})",
                              height=460, margin={"l": 0, "r": 0, "t": 50, "b": 0})
            st.plotly_chart(fig, width="stretch")
            rodape("Fonte: ANEEL e IBGE (estimativas de população), agregado completo da Gold.")
    with col2:
        if not atraso.empty:
            atraso["taxa_atraso_pct"] = atraso.pedidos_atrasados / atraso.pedidos_com_prazo.where(atraso.pedidos_com_prazo > 0) * 100
            pior = atraso.sort_values("taxa_atraso_pct", ascending=False).iloc[0]
            fig = px.choropleth(atraso, geojson=geo, locations="uf", featureidkey="properties.uf", color="taxa_atraso_pct",
                                color_continuous_scale="Oranges", labels={"taxa_atraso_pct": "% com atraso"},
                                hover_data={"pedidos_com_prazo": ":,", "taxa_atraso_pct": ":.1f"})
            fig.update_geos(fitbounds="locations", visible=False)
            fig.update_layout(title=f"{pior.uf} tem a maior taxa de pedidos conectados com atraso ({fmt(pior.taxa_atraso_pct, 1)}%)",
                              height=460, margin={"l": 0, "r": 0, "t": 50, "b": 0})
            st.plotly_chart(fig, width="stretch")
            rodape(FONTE_AMOSTRA + " Pedidos da janela de 2022.")

    if not mod.empty:
        mod["participacao"] = mod.qtd_usinas / mod.groupby("ano").qtd_usinas.transform("sum") * 100
        ultimo = mod[mod.ano == mod.ano.max()].sort_values("participacao", ascending=False).iloc[0]
        fig = px.area(mod, x="ano", y="participacao", color="modalidade", labels={"ano": "Ano de conexão", "participacao": "Participação nas usinas (%)"})
        fig.update_layout(title=f"Em {ultimo.ano}, {ultimo.modalidade.lower()} respondeu por {fmt(ultimo.participacao)}% das usinas conectadas",
                          height=400, legend_title_text="Modalidade")
        st.plotly_chart(fig, width="stretch")
        rodape(FONTE_AMOSTRA)

    col1, col2 = st.columns(2)
    with col1:
        if not fonte.empty:
            fonte["potencia_mw"] = fonte.potencia_kw / 1000
            solar = fonte[fonte.fonte_geracao == "SOLAR"].potencia_mw.sum() / fonte.potencia_mw.sum() * 100
            fig = px.bar(fonte, x="regiao", y="potencia_mw", color="fonte_geracao",
                         labels={"regiao": "Região", "potencia_mw": "Potência na amostra (MW)", "fonte_geracao": "Fonte"})
            fig.update_layout(title=f"Solar é {fmt(solar, 1)}% da potência em todas as regiões", height=420)
            st.plotly_chart(fig, width="stretch")
            rodape(FONTE_AMOSTRA)
    with col2:
        if not porte.empty:
            porte = porte[porte.qtd_usinas >= 30].sort_values("potencia_mediana_kw")
            fig = px.bar(porte, x="potencia_mediana_kw", y="classe_consumo", orientation="h", hover_data={"qtd_usinas": ":,"},
                         labels={"potencia_mediana_kw": "Potência mediana por usina (kW)", "classe_consumo": "Classe de consumo"})
            fig.update_layout(title="Usinas residenciais são as menores; rurais e comerciais, bem maiores", height=420)
            st.plotly_chart(fig, width="stretch")
            rodape(FONTE_AMOSTRA + " Classes com menos de 30 usinas na amostra ficam de fora.")

    col1, col2 = st.columns(2)
    with col1:
        if not prazo.empty:
            top = prazo.head(15).iloc[::-1].assign(rotulo=lambda d: d.sigla + " (" + d.uf + ")")
            fig = px.bar(top, x="mediana_dias", y="rotulo", orientation="h", hover_data={"qtd_pedidos": ":,", "taxa_atraso": ":.1%"},
                         labels={"mediana_dias": "Mediana de dias até a conexão", "rotulo": "Distribuidora (UF)"})
            fig.update_layout(title=f"{top.iloc[-1].rotulo} é a mais lenta: mediana de {fmt(top.iloc[-1].mediana_dias)} dias", height=480)
            st.plotly_chart(fig, width="stretch")
            rodape("Fonte: ANEEL (pedidos de conexão), agregado completo da Gold, janela de 2022, distribuidoras com ≥ 1.000 pedidos na UF. "
                   "Filtros de período e classe não se aplicam a este agregado.")
    with col2:
        if not motivos.empty:
            m = motivos.iloc[::-1]
            fig = px.bar(m, x="qtd_pedidos", y="motivo_situacao", orientation="h",
                         labels={"qtd_pedidos": "Pedidos na amostra", "motivo_situacao": "Motivo da situação"})
            fig.update_layout(title=f"Motivo mais comum: {motivos.iloc[0].motivo_situacao.lower()}", height=480)
            st.plotly_chart(fig, width="stretch")
            rodape(FONTE_AMOSTRA + " Pedidos da janela de 2022.")

    with st.expander("Ver tabelas"):
        for nome, df in [("Potência per capita por UF", pc), ("Atraso por UF", atraso), ("Prazo por distribuidora", prazo)]:
            st.markdown(f"**{nome}**")
            st.dataframe(df, hide_index=True, width="stretch")
    mostrar_tempos()


@st.cache_data(ttl=3600)
def resultados():
    df = pd.read_csv(ROOT / "benchmarks" / "resultados.csv", dtype=str)
    df["tempo"] = pd.to_numeric(df.tempo_s, errors="coerce")
    for c in ["repeticao", "disco_mb", "latencia_rede_ms", "tempo_servidor_ms", "memoria_mb", "shuffle_mb"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def mediana(df, chaves, col="tempo"):
    # repetição 0 é a execução fria: fora da mediana
    quente = df[df.repeticao >= 1]
    return quente.groupby(chaves)[col].agg(mediana="median", desvio="std").reset_index()


def desempenho():
    df = resultados()
    st.title("Desempenho: quando o processamento distribuído compensa")
    st.caption("Mediana de 5 execuções (a 1ª, fria, fica de fora); barras de erro = desvio-padrão. Cluster Docker local: 2 NodeManagers, 8 núcleos.")
    fonte_b = "Fonte: benchmarks/resultados.csv (experimentos E1–E12 do projeto)."

    def secao(exp):
        d = df[df.experimento == exp]
        if d.empty:
            st.info(f"{exp}: ainda sem resultados.")
        return d

    col1, col2 = st.columns(2)
    with col1:
        d = secao("E1")
        if not d.empty:
            m = mediana(d, ["tecnologia", "fracao_dados"])
            m["fracao"] = m.fracao_dados.astype(float)
            fig = px.line(m, x="fracao", y="mediana", color="tecnologia", markers=True, log_y=True, error_y="desvio",
                          labels={"fracao": "Fração da base de pedidos (1,0 = 58 mi de linhas)", "mediana": "Tempo (s, escala log)", "tecnologia": "Tecnologia"})
            falhas = d[d.tempo.isna()][["tecnologia", "fracao_dados", "tempo_s"]].drop_duplicates()
            fig.update_layout(title="E1: tempo por tecnologia e tamanho dos dados", height=420)
            st.plotly_chart(fig, width="stretch")
            for _, f in falhas.iterrows():
                st.caption(f"{f.tecnologia} na fração {f.fracao_dados}: {f.tempo_s}")
            rodape(fonte_b)
    with col2:
        d = secao("E4")
        if not d.empty:
            m = mediana(d, ["executores"])
            m["n"] = m.executores.astype(int)
            m = m.sort_values("n")
            m["speedup"] = m.mediana.iloc[0] / m.mediana
            fig = go.Figure([go.Scatter(x=m.n, y=m.n, name="ideal (linear)", line={"dash": "dot", "color": "#666666"}),
                             go.Scatter(x=m.n, y=m.speedup, name="medido", mode="lines+markers", line={"color": CORES[0], "width": 2}, marker={"size": 9})])
            fig.update_layout(title=f"E4: com 4 executores o job fica {fmt(m.speedup.iloc[-1], 1)}× mais rápido", height=420,
                              xaxis_title="Executores", yaxis_title="Speedup = t(1) / t(n)", template="plotly_white")
            st.plotly_chart(fig, width="stretch")
            rodape(fonte_b)

    col1, col2 = st.columns(2)
    with col1:
        d = secao("E7")
        if not d.empty:
            d = d.sort_values("disco_mb", ascending=False)
            fig = px.bar(d, x="formato", y="disco_mb", text=d.disco_mb.map(lambda v: f"{fmt(v)} MB"),
                         labels={"formato": "Formato", "disco_mb": "Tamanho no HDFS (MB, sem réplicas)"})
            fig.update_layout(title=f"E7: Parquet zstd ocupa {fmt(d.disco_mb.min() / d[d.formato == 'csv'].disco_mb.iloc[0] * 100, 0)}% do CSV", height=420)
            st.plotly_chart(fig, width="stretch")
            rodape(fonte_b)
    with col2:
        d = secao("E2")
        if not d.empty:
            m = mediana(d, ["formato"]).sort_values("mediana", ascending=False)
            fig = px.bar(m, x="formato", y="mediana", error_y="desvio", labels={"formato": "Formato", "mediana": "Tempo da consulta (s)"})
            fig.update_layout(title="E2: a mesma agregação em cada formato (base inteira, 4 executores)", height=420)
            st.plotly_chart(fig, width="stretch")
            rodape(fonte_b)

    d = secao("E8")
    if not d.empty:
        m = mediana(d, ["consulta", "formato"])
        m["camada"] = m.formato.str.replace("parquet_", "").str.capitalize()
        m["q"] = m.consulta.str[:3].str.upper()
        fig = px.bar(m, x="q", y="mediana", color="camada", barmode="group", error_y="desvio",
                     labels={"q": "Consulta", "mediana": "Tempo (s)", "camada": "Camada"})
        fig.update_layout(title="E8: as 10 consultas na estrela montada sobre a Silver × na Gold materializada", height=420)
        st.plotly_chart(fig, width="stretch")
        rodape(fonte_b)

    servidor = pd.concat([
        mediana(df[df.experimento == "E9"], ["consulta"], "tempo_servidor_ms").assign(tecnologia="Supabase (servidor)"),
        mediana(df[df.experimento == "E10"], ["consulta"], "tempo_servidor_ms").assign(tecnologia="MongoDB Atlas (servidor)"),
        mediana(df[df.experimento == "E12"], ["consulta"]).assign(tecnologia="Spark SQL (local)").pipe(
            lambda x: x.assign(mediana=x.mediana * 1000, desvio=x.desvio * 1000)),
    ])
    if not servidor.empty:
        servidor["q"] = servidor.consulta.str[:3].str.upper()
        fig = px.bar(servidor, x="q", y="mediana", color="tecnologia", barmode="group", error_y="desvio", log_y=True,
                     labels={"q": "Consulta", "mediana": "Tempo de processamento (ms, escala log)", "tecnologia": ""})
        fig.update_layout(title="E9, E10 e E12: as 10 consultas sobre o recorte, sem contar a rede", height=440)
        st.plotly_chart(fig, width="stretch")
        rodape(fonte_b + " Tempo do servidor: EXPLAIN ANALYZE (Postgres) e executionTimeMillis (Mongo); Spark: tempo do job.")

    col1, col2 = st.columns(2)
    with col1:
        d = secao("E11")
        if not d.empty:
            d = d[d.repeticao >= 1]
            fig = px.box(d, x="tecnologia", y="latencia_rede_ms", color="tecnologia", points=False,
                         labels={"tecnologia": "Serviço", "latencia_rede_ms": "Latência (ms)"})
            regioes = d.groupby("tecnologia").regiao.first().to_dict()
            fig.update_layout(title="E11: latência de rede (SELECT 1 / ping) a partir da máquina local", height=400, showlegend=False)
            st.plotly_chart(fig, width="stretch")
            rodape(fonte_b + " Regiões: " + ", ".join(f"{k} {v}" for k, v in regioes.items()) + ".")
    with col2:
        outros = []
        for exp, nome in [("E3", "E3 schema"), ("E5", "E5 join"), ("E6", "E6 partição")]:
            d = df[df.experimento == exp]
            if not d.empty:
                outros.append(mediana(d, ["formato"]).assign(experimento=nome))
        if outros:
            m = pd.concat(outros)
            fig = px.bar(m, x="formato", y="mediana", color="experimento", error_y="desvio",
                         labels={"formato": "Configuração", "mediana": "Tempo (s)", "experimento": "Experimento"})
            fig.update_layout(title="E3, E5 e E6: inferência de schema, tipo de join e partição", height=400)
            st.plotly_chart(fig, width="stretch")
            rodape(fonte_b)

    with st.expander("Ver resumo em tabela"):
        st.dataframe(mediana(df, ["experimento", "tecnologia", "formato", "fracao_dados", "executores"]), hide_index=True, width="stretch")


st.session_state.params = sidebar()
st.navigation([st.Page(visao_geral, title="Visão geral", icon="📊", default=True),
               st.Page(analises, title="Análises", icon="🗺️"),
               st.Page(desempenho, title="Desempenho", icon="⏱️")]).run()
