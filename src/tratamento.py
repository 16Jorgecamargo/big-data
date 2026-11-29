import argparse
import csv
import re
import time
import unicodedata
from pathlib import Path

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

MIN_DATE = "2012-01-01"
ROOT = Path(__file__).resolve().parent.parent
BRONZE = ROOT / "data" / "bronze"
SILVER = ROOT / "data" / "silver"
LOG_PATH = ROOT / "reports" / "log_limpeza.csv"
LOG_FIELDS = ["problema", "decisao", "justificativa", "linhas_antes", "linhas_depois", "linhas_afetadas"]
WINDOW = ("2022-01-07", "2023-01-07")
MAX_POWER_KW = 5000
MICRO_MAX_KW = 75
POP_YEARS = (2021, 2025)

MODALIDADE = {
    "GERACAO NA PROPRIA UC": "GERACAO LOCAL",
    "AUTO CONSUMO REMOTO": "AUTOCONSUMO REMOTO",
    "COMPARTILHADA": "GERACAO COMPARTILHADA",
    "CONDOMINIO": "EMUCS",
    "EMUC": "EMUCS",
}
# A4a/B4a/AS não existem no dicionário; AS é o A5 (subterrâneo) do PDF
SUBGRUPO = {"AS": "A5", "A4A": "A4", "B4A": "B4"}
FONTE = {
    "UFV": "SOLAR", "RADIACAO SOLAR": "SOLAR",
    "CGH": "HIDRAULICA", "POTENCIAL HIDRAULICO": "HIDRAULICA",
    "EOL": "EOLICA", "CINETICA DO VENTO": "EOLICA",
}
CLASSE_CONSUMO = {"REBR": "RESIDENCIAL BAIXA RENDA", "RE": "RESIDENCIAL"}

REGIAO_BY_UF_CODE = {
    "1": "Norte",
    "2": "Nordeste",
    "3": "Sudeste",
    "4": "Sul",
    "5": "Centro-Oeste",
}


def to_snake(name: str) -> str:
    ascii_name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", ascii_name)
    s = re.sub(r"([A-Z])([A-Z][a-z])", r"\1_\2", s)
    return s.lower()


def parse_date(col: Column, max_date) -> Column:
    if isinstance(max_date, str):
        max_date = F.lit(max_date).cast("date")
    # try_ devolve null em vez de estourar no modo ANSI (ligado por padrão no Spark 4)
    parsed = F.coalesce(
        F.try_to_timestamp(F.trim(col), F.lit("yyyy-MM-dd")),
        F.try_to_timestamp(F.trim(col), F.lit("dd/MM/yyyy")),
    ).cast("date")
    in_range = (parsed >= F.lit(MIN_DATE).cast("date")) & (parsed <= max_date)
    return F.when(in_range, parsed)


def parse_decimal(col: Column) -> Column:
    # vírgula é decimal e ponto é milhar no padrão da ANEEL
    s = F.regexp_replace(F.regexp_replace(F.trim(col), r"\.", ""), ",", ".")
    return F.when(s.rlike(r"^-?\d*\.?\d+$"), s.cast("double"))


def days_between(start: Column, end: Column) -> Column:
    return F.when(end >= start, F.datediff(end, start))


def person_type(col: Column) -> Column:
    # o pedido traz CPF/CNPJ com máscara; o tamanho ainda diz PF ou PJ
    s = F.regexp_replace(col, r"[^0-9*]", "")
    return (
        F.when(s.rlike(r"^9+$"), F.lit("ignorado"))
        .when(F.length(s) == 11, F.lit("PF"))
        .when(F.length(s) == 14, F.lit("PJ"))
        .otherwise(F.lit("ignorado"))
    )


def log_step(log, problema, decisao, justificativa, before, after, affected=None):
    log.append({
        "problema": problema,
        "decisao": decisao,
        "justificativa": justificativa,
        "linhas_antes": before,
        "linhas_depois": after,
        "linhas_afetadas": before - after if affected is None else affected,
    })


def cat(col, mapping=None):
    s = F.upper(F.trim(F.regexp_replace(col, r"\s+", " ")))
    s = F.translate(s, "ÁÀÂÃÉÊÍÓÔÕÚÇ", "AAAAEEIOOOUC")
    s = F.coalesce(F.when(s != "", s), F.lit("ignorado"))
    if mapping:
        m = F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv])
        s = F.coalesce(F.try_element_at(m, s), s)
    return s


def fonte_of(col):
    f = cat(col, FONTE)
    return F.when(f.isin("SOLAR", "HIDRAULICA", "EOLICA", "ignorado"), f).otherwise("OUTROS")


def regiao_of(code_col):
    m = F.create_map(*[F.lit(x) for kv in REGIAO_BY_UF_CODE.items() for x in kv])
    return F.coalesce(F.try_element_at(m, F.substring(code_col, 1, 1)), F.lit("ignorado"))


def blank(col):
    return F.length(F.trim(F.coalesce(col, F.lit("")))) == 0


def dedup_requests(df):
    """Um pedido = (distribuidora, protocolo); vale a foto mensal mais recente."""
    date_cols = ["dat_inj", "dat_vistoria", "dat_orcamento_conexao"]
    score = sum(F.when(~blank(F.col(c)), 1).otherwise(0) for c in date_cols)
    d = (
        df.withColumn("k_dist", F.upper(F.trim("sig_agente_distribuicao")))
        .withColumn("k_prot", F.trim("num_protocolo"))
        .withColumn("k_foto", parse_date(F.col("dat_prz_envio"), "2100-01-01"))
        .withColumn("k_score", score)
    )
    per_foto = d.groupBy("k_dist", "k_prot", "k_foto").agg(
        F.count("*").alias("n"), F.max(F.struct("k_score", *df.columns)).alias("r")
    )
    best = per_foto.groupBy("k_dist", "k_prot").agg(F.max(F.struct("k_foto", "n", "r")).alias("b"))
    return best.select(
        "b.r.*",
        (F.upper(F.col("k_prot")).contains("E+") | (F.col("b.n") > 1)).alias("protocolo_ambiguo"),
        F.col("b.n").alias("linhas_na_foto"),
    ).drop("k_score")


def outlier_fences(df):
    rows = df.groupBy("classe_gd").agg(F.percentile_approx("potencia_kw", [0.25, 0.75]).alias("q")).collect()
    return {r["classe_gd"]: (r["q"][0] - 1.5 * (r["q"][1] - r["q"][0]), r["q"][1] + 1.5 * (r["q"][1] - r["q"][0])) for r in rows if r["classe_gd"] and r["q"][0] is not None}


def outlier_flag(fences):
    expr = F.lit(False)
    for classe, (lo, hi) in fences.items():
        expr = F.when((F.col("classe_gd") == classe) & ((F.col("potencia_kw") < lo) | (F.col("potencia_kw") > hi)), True).otherwise(expr)
    return expr


def clean_power(raw_col):
    p = parse_decimal(raw_col)
    return p, F.when((p > 0) & (p <= MAX_POWER_KW), p)


def read_bronze(spark, name, ufs, anos=None):
    df = spark.read.parquet(str(BRONZE / name))
    if ufs:
        df = df.filter(F.col("uf").isin(ufs))
    if anos:
        df = df.filter(F.col("ano").isin(anos))
    return df.toDF(*[to_snake(c) for c in df.columns])


def process_requests(spark, args, log, pop, ibge_codes, read=read_bronze, silver=SILVER, bc=F.broadcast):
    raw = read(spark, "pedidos", args.ufs, args.anos)
    keep = [
        "sig_agente_distribuicao", "cod_municipio_ibge", "nom_municipio", "dat_solicitacao",
        "dat_prz_envio", "dat_inj", "dat_lim", "dat_orcamento_conexao", "dat_vistoria", "dsc_fonte_geracao",
        "dsc_modalidade", "dsc_motivo_situacao", "dsc_necessidade_obras", "dsc_situacao_conexao",
        "dsc_status_conexao", "dsc_subgrupo_tarifario", "mda_potencia", "num_protocolo", "uf", "ano",
        "dat_geracao_conjunto_dados",
    ]
    raw_n = raw.count()
    log_step(log, "pedidos: nomes de colunas em CamelCase e tudo texto na bronze",
             "Renomear para snake_case e converter tipos só na silver (datas e decimais com regras próprias)",
             "Bronze fica intocada; cast tolerante devolve nulo em vez de estourar", raw_n, raw_n, 0)
    d = dedup_requests(raw.select(*keep)).persist(StorageLevel.MEMORY_AND_DISK)
    n = d.count()
    log_step(log, "pedidos: cada pedido se repete em várias fotos mensais (DatPrzEnvio)",
             "Um pedido = (distribuidora, protocolo com trim); fica a linha de maior DatPrzEnvio, desempate pelas datas mais avançadas",
             "A foto mais recente traz o estado atual do pedido; contar linhas brutas inflaria os pedidos", raw_n, n)
    max_date = d.agg(F.max(F.col("dat_geracao_conjunto_dados").cast("date"))).first()[0]
    mx = F.lit(max_date)

    dates = {"dat_solicitacao": "dat_solicitacao", "dat_foto": "dat_prz_envio", "dat_conexao": "dat_inj",
             "dat_limite": "dat_lim", "dat_orcamento": "dat_orcamento_conexao", "dat_vistoria": "dat_vistoria"}
    p, power = clean_power(F.col("mda_potencia"))
    cod_raw = F.trim("cod_municipio_ibge")
    s = d.select(
        F.trim("num_protocolo").alias("num_protocolo"),
        cod_raw.alias("cod_raw"),
        F.trim("nom_municipio").alias("municipio"),
        F.when(F.col("uf") == "desconhecido", F.lit("ignorado")).otherwise(F.col("uf")).alias("uf"),
        regiao_of(cod_raw).alias("regiao"),
        cat(F.col("sig_agente_distribuicao")).alias("distribuidora"),
        fonte_of(F.col("dsc_fonte_geracao")).alias("fonte_geracao"),
        cat(F.col("dsc_modalidade"), MODALIDADE).alias("modalidade"),
        cat(F.col("dsc_subgrupo_tarifario"), SUBGRUPO).alias("subgrupo_tarifario"),
        power.alias("potencia_kw"),
        F.when(p.isNotNull() & ~((p > 0) & (p <= MAX_POWER_KW)), True).otherwise(False).alias("a_pot_invalida"),
        # a foto mais recente (2026-10-31) é posterior à geração do conjunto, então só vale o limite inferior
        *[parse_date(F.col(raw_c), "2100-01-01" if name == "dat_foto" else mx).alias(name) for name, raw_c in dates.items()],
        *[(~blank(F.col(raw_c)) & parse_date(F.col(raw_c), mx).isNull()).alias(f"a_inv_{name}") for name, raw_c in dates.items() if name != "dat_foto"],
        cat(F.col("dsc_situacao_conexao")).alias("situacao"),
        cat(F.col("dsc_status_conexao")).alias("status"),
        # motivo vazio quer dizer "pedido sem não aceitação", então fica nulo
        F.when(~blank(F.col("dsc_motivo_situacao")), F.trim(F.regexp_replace("dsc_motivo_situacao", r"\s+", " "))).alias("motivo_situacao"),
        cat(F.col("dsc_necessidade_obras")).alias("necessidade_obras"),
        F.col("protocolo_ambiguo"),
        F.col("linhas_na_foto"),
        F.col("ano").alias("ano_bronze"),
        (blank(F.col("dsc_fonte_geracao")) | blank(F.col("dsc_modalidade")) | blank(F.col("dsc_subgrupo_tarifario"))
         | blank(F.col("dsc_situacao_conexao")) | blank(F.col("dsc_status_conexao")) | blank(F.col("dsc_necessidade_obras"))).alias("a_cat_vazia"),
        (F.upper(F.trim("dsc_subgrupo_tarifario")) != F.upper(cat(F.col("dsc_subgrupo_tarifario"), SUBGRUPO))).alias("a_cat_mapeada"),
    )
    s = s.withColumn("classe_gd", F.when(F.col("potencia_kw") <= MICRO_MAX_KW, "micro").when(F.col("potencia_kw").isNotNull(), "mini"))
    fences = outlier_fences(s)
    s = (
        s.withColumn("flag_outlier_potencia", outlier_flag(fences))
        .withColumn("ano_mes", F.date_format("dat_solicitacao", "yyyy-MM"))
        .withColumn("dias_ate_conexao", days_between(F.col("dat_solicitacao"), F.col("dat_conexao")).cast("int"))
        .withColumn("atrasado", F.when(F.col("dat_conexao").isNotNull() & F.col("dat_limite").isNotNull(), F.col("dat_conexao") > F.col("dat_limite")))
        .withColumn("dentro_da_janela", F.coalesce(F.col("dat_solicitacao").between(WINDOW[0], WINDOW[1]), F.lit(False)))
        .withColumn("pop_ano", F.when(F.year("dat_solicitacao").between(*POP_YEARS), F.year("dat_solicitacao")))
        .join(bc(ibge_codes), F.col("cod_raw") == F.col("ibge_cod"), "left")
        .join(bc(pop), (F.col("cod_raw") == F.col("pop_cod")) & (F.col("pop_ano") == F.col("pop_ano_ref")), "left")
        .withColumn("cod_municipio", F.when(F.col("ibge_cod").isNotNull(), F.col("cod_raw")).otherwise(F.lit("ignorado")))
        .withColumn("ano", F.coalesce(F.year("dat_solicitacao").cast("string"), F.lit("desconhecido")))
        .withColumn("a_cod_fora_ibge", F.col("ibge_cod").isNull())
        .withColumn("a_pop_sem_match", F.col("populacao").isNull())
        .withColumn("a_pop_ano_nulo", F.col("dat_solicitacao").isNull())
        .withColumn("a_pop_ano_fora", F.col("dat_solicitacao").isNotNull() & F.col("pop_ano").isNull())
        .withColumn("a_ord_conexao", F.col("dat_conexao") < F.col("dat_solicitacao"))
        .withColumn("a_ord_vistoria", F.col("dat_vistoria") < F.col("dat_solicitacao"))
        .withColumn("a_ord_orcamento", F.col("dat_orcamento") < F.col("dat_solicitacao"))
        .withColumn("a_ord_limite", F.col("dat_limite") < F.col("dat_solicitacao"))
        .withColumn("a_fora_janela", ~F.col("dentro_da_janela"))
        .withColumn("a_ambiguo", F.col("protocolo_ambiguo"))
        .withColumn("a_outlier", F.col("flag_outlier_potencia"))
        .withColumn("a_fonte_outros", F.col("fonte_geracao") == "OUTROS")
        .withColumn("a_repetido_foto", F.col("linhas_na_foto") - 1)
        .withColumn("a_atrasado", F.col("atrasado"))
    )
    acols = [c for c in s.columns if c.startswith("a_")]
    r = s.agg(*[F.sum(F.col(c).cast("long")).alias(c) for c in acols]).first().asDict()
    r = {k: v or 0 for k, v in r.items()}

    log_step(log, "pedidos: linhas idênticas e protocolos repetidos na mesma foto",
             "Resolvidas pelo grão do pedido (não precisa dropDuplicates separado); contagem = linhas repetidas dentro da foto mais recente",
             "Evita contar o mesmo pedido duas vezes", n, n, r["a_repetido_foto"])
    log_step(log, "pedidos: protocolo em notação científica ('E+') ou colidindo na mesma foto",
             "Manter na silver com protocolo_ambiguo=true; excluir das contagens por pedido na gold",
             "A chave (distribuidora, protocolo) junta pedidos diferentes nesses casos", n, n, r["a_ambiguo"])
    for name in dates:
        if name == "dat_foto":
            continue
        log_step(log, f"pedidos: {name} inválida (fora de {MIN_DATE}..{max_date} ou não interpretável)",
                 "Nulificar a data e manter a linha", "Datas como 0222 ou 9999 distorcem durações; nulo não distorce", n, n, r[f"a_inv_{name}"])
    for col, label in [("conexao", "dat_conexao"), ("vistoria", "dat_vistoria"), ("orcamento", "dat_orcamento"), ("limite", "dat_limite")]:
        log_step(log, f"pedidos: {label} anterior à solicitação",
                 "Manter a data; duração fica nula (days_between nunca devolve negativo)", "Ordem impossível não pode virar duração", n, n, r[f"a_ord_{col}"])
    log_step(log, "pedidos: solicitação fora da janela oficial 2022-01-07..2023-01-07",
             "Marcar dentro_da_janela=false e manter", "Q3/Q4 só valem na janela; fora dela fica para checagem", n, n, r["a_fora_janela"])
    log_step(log, f"pedidos: potência <= 0 ou > {MAX_POWER_KW} kW", "Nulificar a potência e manter a linha",
             "5.000 kW é o teto da minigeração; valor <= 0 é erro de cadastro; sem imputar", n, n, r["a_pot_invalida"])
    log_step(log, "pedidos: outliers de potência por classe_gd",
             "Marcar flag_outlier_potencia (cerca IQR 1,5x por classe: " + "; ".join(f"{k}: [{lo:.2f}, {hi:.2f}]" for k, (lo, hi) in fences.items()) + ") sem remover",
             "Sistemas grandes são reais; só sinalizar", n, n, r["a_outlier"])
    log_step(log, "pedidos: categorias vazias", "Trocar vazio por 'ignorado' (motivo_situacao fica nulo: vazio significa sem não aceitação)",
             "Evita perder linhas em agrupamentos", n, n, r["a_cat_vazia"])
    log_step(log, "pedidos: subgrupo fora do dicionário e caixa/espaços diferentes",
             "trim, caixa alta, sem acento; mapa AS->A5, A4a->A4, B4a->B4; modalidade e fonte também mapeadas",
             "Mesma categoria com rótulos distintos quebra agrupamentos e comparação com as usinas", n, n, r["a_cat_mapeada"])
    log_step(log, "pedidos: município fora do IBGE (vazio, malformado ou inexistente)",
             "Manter com cod_municipio='ignorado'; fica fora das taxas por habitante", "Sem código válido não há população", n, n, r["a_cod_fora_ibge"])
    log_step(log, "pedidos: CPF/CNPJ e nome do titular (dado pessoal)", "Descartar NumCPFCNPJ e o nome; tipo_pessoa não existe nos pedidos",
             "LGPD; o NumCPFCNPJ dos pedidos é o CNPJ da distribuidora (igual ao NumCNPJDistribuidora das usinas), então tipo_pessoa seria sempre PJ e enganaria", n, n, 0)
    log_step(log, "pedidos: fonte de geração fora de solar/hidráulica/eólica", "Mapear para 'OUTROS'", "Poucas linhas; agrupar evita categorias soltas", n, n, r["a_fonte_outros"])
    log_step(log, "pedidos: colunas constantes ou sem uso", "Descartar DatGeracaoConjuntoDados (constante), NomUF (a partição uf já traz a sigla) e demais campos fora do modelo",
             "Sem informação nova; colunas, não linhas, são afetadas", n, n, 0)
    log_step(log, "pedidos: população por município e ano",
             f"Junção por (cod_municipio, ano de dat_solicitacao); sem data, ano fora de {POP_YEARS[0]}..{POP_YEARS[1]} ou município 'ignorado' ficam sem população (sem clipar)",
             f"População só existe de {POP_YEARS[0]} a {POP_YEARS[1]}. Sem correspondência: {r['a_pop_sem_match']} ({100 * r['a_pop_sem_match'] / max(n, 1):.2f}%): {r['a_pop_ano_nulo']} sem data, {r['a_pop_ano_fora']} com ano fora do intervalo, {r['a_cod_fora_ibge']} com município ignorado (podem se sobrepor)",
             n, n, r["a_pop_sem_match"])
    log_step(log, "pedidos: variáveis derivadas",
             "dat_conexao=DatInj (início da injeção); dias_ate_conexao; atrasado = dat_conexao > dat_limite (nulo se faltar uma); ano_mes; classe_gd (micro <= 75 kW); regiao pelo 1º dígito do código do município",
             "Insumo da gold; colunas novas, nenhuma linha alterada", n, n, 0)

    out = s.select(
        "num_protocolo", "cod_municipio", "municipio", "uf", "regiao", F.col("distribuidora"), "fonte_geracao", "modalidade",
        "subgrupo_tarifario", "potencia_kw", "dat_solicitacao", "dat_vistoria", "dat_orcamento", "dat_conexao", "dat_limite",
        "dat_foto", "situacao", "status", "motivo_situacao", "necessidade_obras", "ano_mes",
        "dias_ate_conexao", "atrasado", "classe_gd", "populacao", "flag_outlier_potencia", "protocolo_ambiguo",
        "dentro_da_janela", "ano",
    )
    out.repartition("ano", "uf").write.mode("overwrite").partitionBy("ano", "uf").parquet(f"{silver}/pedidos")
    d.unpersist()
    return raw_n, n, r["a_pop_sem_match"]


def process_plants(spark, args, log, pop, ibge_codes, read=read_bronze, silver=SILVER, bc=F.broadcast):
    raw = read(spark, "usinas", args.ufs)
    keep = [
        "cod_empreendimento", "sig_agente", "cod_municipio_ibge", "nom_municipio", "dsc_classe_consumo",
        "dsc_sub_grupo_tarifario", "cod_u_fibge", "dsc_modalidade_habilitado", "qtd_uc_recebe_credito",
        "dsc_fonte_geracao", "dsc_porte", "mda_potencia_instalada_kw", "num_cpfcnpj", "sig_tipo_consumidor",
        "dth_atualiza_cadastral_empreend", "uf", "dat_geracao_conjunto_dados",
    ]
    raw_n = raw.count()
    log_step(log, "usinas: nomes em CamelCase e tudo texto na bronze", "Renomear para snake_case e converter tipos só na silver",
             "Bronze fica intocada", raw_n, raw_n, 0)
    u = raw.select(*keep)
    first = "dth_atualiza_cadastral_empreend"
    u = (
        u.groupBy("cod_empreendimento")
        .agg(F.max(F.struct(first, *[c for c in keep if c not in (first, "cod_empreendimento")])).alias("r"))
        .select("cod_empreendimento", "r.*")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    n = u.count()
    log_step(log, "usinas: mesmo cod_empreendimento em mais de uma linha (inclui duplicatas exatas)", "Ficar com a atualização cadastral mais recente",
             "Uma usina = um código", raw_n, n)
    max_date = u.agg(F.max(F.col("dat_geracao_conjunto_dados").cast("date"))).first()[0]
    mx = F.lit(max_date)

    t = read(spark, "usinas_tecnicas_fv", None)
    t_n = t.count()
    date_ok = F.trim("dat_conexao").rlike(r"^\d{4}-\d{2}-\d{2}$") | F.trim("dat_conexao").rlike(r"^\d{2}/\d{2}/\d{4}$")
    t = t.filter(blank(F.col("dat_conexao")) | date_ok)
    t_ok = t.count()
    log_step(log, "técnicas FV: linhas com colunas deslocadas (DatConexao não é data e campos numéricos com texto)",
             "Descartar as linhas", "Os valores não são recuperáveis", t_n, t_ok)
    t = t.withColumn("cod_geracao_distribuida", F.trim("cod_geracao_distribuida")).dropDuplicates(["cod_geracao_distribuida"]).select(
        "cod_geracao_distribuida",
        F.col("dat_conexao").alias("t_dat_conexao"),
        F.col("nom_fabricante_modulo").alias("t_fab_modulo"),
        F.col("nom_fabricante_inversor").alias("t_fab_inversor"),
        F.col("qtd_modulos").alias("t_qtd_modulos"),
        F.col("mda_area_arranjo").alias("t_area"),
    )
    t_dedup = t.count()
    log_step(log, "técnicas FV: chave repetida", "Manter uma linha por código", "Evita multiplicar usinas no join", t_ok, t_dedup)

    p, power = clean_power(F.col("mda_potencia_instalada_kw"))
    qtd_mod, area = parse_decimal(F.col("t_qtd_modulos")), parse_decimal(F.col("t_area"))
    cod_raw = F.trim("cod_municipio_ibge")
    dat_con = parse_date(F.col("t_dat_conexao"), mx)
    s = (
        u.join(t, F.trim(u["cod_empreendimento"]) == t["cod_geracao_distribuida"], "left")
        .select(
            F.trim("cod_empreendimento").alias("cod_empreendimento"),
            cod_raw.alias("cod_raw"),
            F.trim("nom_municipio").alias("municipio"),
            F.when(F.col("uf") == "desconhecido", F.lit("ignorado")).otherwise(F.col("uf")).alias("uf"),
            regiao_of(F.trim("cod_u_fibge")).alias("regiao"),
            cat(F.col("sig_agente")).alias("distribuidora"),
            cat(F.col("dsc_classe_consumo"), CLASSE_CONSUMO).alias("classe_consumo"),
            cat(F.col("dsc_sub_grupo_tarifario"), SUBGRUPO).alias("subgrupo_tarifario"),
            cat(F.col("dsc_modalidade_habilitado"), MODALIDADE).alias("modalidade"),
            fonte_of(F.col("dsc_fonte_geracao")).alias("fonte_geracao"),
            cat(F.col("dsc_porte")).alias("porte"),
            power.alias("potencia_kw"),
            F.when(p.isNotNull() & ~((p > 0) & (p <= MAX_POWER_KW)), True).otherwise(False).alias("a_pot_invalida"),
            parse_decimal(F.col("qtd_uc_recebe_credito")).cast("int").alias("qtd_uc_credito"),
            F.when(person_type(F.col("num_cpfcnpj")) != "ignorado", person_type(F.col("num_cpfcnpj")))
            .when(F.trim("sig_tipo_consumidor").isin("PF", "PJ"), F.trim("sig_tipo_consumidor"))
            .otherwise("ignorado").alias("tipo_pessoa"),
            dat_con.alias("dat_conexao"),
            (~blank(F.col("t_dat_conexao")) & dat_con.isNull()).alias("a_dat_invalida"),
            cat(F.col("t_fab_modulo")).alias("fabricante_modulo"),
            cat(F.col("t_fab_inversor")).alias("fabricante_inversor"),
            F.when((qtd_mod > 0) & (qtd_mod <= 20000), qtd_mod.cast("long")).alias("qtd_modulos"),
            (qtd_mod.isNotNull() & ~((qtd_mod > 0) & (qtd_mod <= 20000))).alias("a_modulos_invalido"),
            F.when((area > 0) & (area <= 100000), area).alias("area_arranjo_m2"),
            (area.isNotNull() & ~((area > 0) & (area <= 100000))).alias("a_area_invalida"),
            F.col("cod_geracao_distribuida").isNull().alias("a_sem_tecnica"),
            (blank(F.col("dsc_classe_consumo")) | blank(F.col("dsc_sub_grupo_tarifario")) | blank(F.col("dsc_modalidade_habilitado")) | blank(F.col("dsc_fonte_geracao"))).alias("a_cat_vazia"),
            (F.upper(F.trim("dsc_sub_grupo_tarifario")) != F.upper(cat(F.col("dsc_sub_grupo_tarifario"), SUBGRUPO))).alias("a_cat_mapeada"),
        )
        .withColumn("classe_gd", F.when(F.col("potencia_kw") <= MICRO_MAX_KW, "micro").when(F.col("potencia_kw").isNotNull(), "mini"))
    )
    fences = outlier_fences(s)
    s = (
        s.withColumn("flag_outlier_potencia", outlier_flag(fences))
        .withColumn("ano_mes", F.date_format("dat_conexao", "yyyy-MM"))
        .withColumn("tem_tecnica", ~F.col("a_sem_tecnica"))
        .withColumn("pop_ano", F.lit(POP_YEARS[1]))
        .join(bc(ibge_codes), F.col("cod_raw") == F.col("ibge_cod"), "left")
        .join(bc(pop), (F.col("cod_raw") == F.col("pop_cod")) & (F.col("pop_ano") == F.col("pop_ano_ref")), "left")
        .withColumn("cod_municipio", F.when(F.col("ibge_cod").isNotNull(), F.col("cod_raw")).otherwise(F.lit("ignorado")))
        .withColumn("a_cod_fora_ibge", F.col("ibge_cod").isNull())
        .withColumn("a_pop_sem_match", F.col("populacao").isNull())
        .withColumn("a_outlier", F.col("flag_outlier_potencia"))
        .withColumn("a_sem_data", F.col("dat_conexao").isNull())
        .withColumn("a_pessoa_ignorada", F.col("tipo_pessoa") == "ignorado")
        .withColumn("a_fonte_outros", F.col("fonte_geracao") == "OUTROS")
    )
    acols = [c for c in s.columns if c.startswith("a_")]
    r = {k: v or 0 for k, v in s.agg(*[F.sum(F.col(c).cast("long")).alias(c) for c in acols]).first().asDict().items()}

    log_step(log, "usinas: sem linha nas técnicas FV (junção left por CodEmpreendimento = CodGeracaoDistribuida)",
             "Manter a usina com fabricante, módulos, área e dat_conexao nulos",
             f"{r['a_sem_tecnica']} sem técnica ({100 * r['a_sem_tecnica'] / max(n, 1):.2f}%); {r['a_sem_data']} ficam sem dat_conexao e fora da série mensal",
             n, n, r["a_sem_tecnica"])
    log_step(log, f"técnicas FV: DatConexao fora de {MIN_DATE}..{max_date}", "Nulificar a data e manter a usina", "Data absurda distorce a série temporal", n, n, r["a_dat_invalida"])
    log_step(log, "técnicas FV: módulos > 20.000 ou <= 0", "Nulificar qtd_modulos", "Fisicamente impossível para micro/minigeração", n, n, r["a_modulos_invalido"])
    log_step(log, "técnicas FV: área do arranjo > 100.000 m² ou <= 0", "Nulificar area_arranjo_m2", "Fisicamente impossível", n, n, r["a_area_invalida"])
    log_step(log, f"usinas: potência <= 0 ou > {MAX_POWER_KW} kW", "Nulificar e manter a linha", "Mesmo critério dos pedidos", n, n, r["a_pot_invalida"])
    log_step(log, "usinas: outliers de potência por classe_gd",
             "Marcar flag_outlier_potencia (cerca IQR 1,5x por classe: " + "; ".join(f"{k}: [{lo:.2f}, {hi:.2f}]" for k, (lo, hi) in fences.items()) + ") sem remover",
             "Sistemas grandes são reais", n, n, r["a_outlier"])
    log_step(log, "usinas: categorias vazias", "Trocar vazio por 'ignorado'", "Evita perder linhas em agrupamentos", n, n, r["a_cat_vazia"])
    log_step(log, "usinas: subgrupo/modalidade/fonte/classe com rótulos e caixas diferentes",
             "trim, caixa alta, sem acento e mapas (modalidade e fonte alinhadas aos pedidos; REBR -> RESIDENCIAL BAIXA RENDA)",
             "Permite comparar usinas e pedidos", n, n, r["a_cat_mapeada"])
    log_step(log, "usinas: fonte fora de solar/hidráulica/eólica", "Mapear para 'OUTROS'", "Poucas linhas; agrupar evita categorias soltas", n, n, r["a_fonte_outros"])
    log_step(log, "usinas: município fora do IBGE", "Manter com cod_municipio='ignorado'", "Sem código válido não há população", n, n, r["a_cod_fora_ibge"])
    log_step(log, "usinas: CPF/CNPJ e nome do titular (dado pessoal)", "CPF/CNPJ vira tipo_pessoa (cai para SigTipoConsumidor se ilegível); nome nunca sai da bronze",
             f"LGPD; {r['a_pessoa_ignorada']} linhas ficam 'ignorado'", n, n, 0)
    log_step(log, "usinas: colunas 100% vazias ou constantes",
             "Descartar CodSubGrupoTarifario, SigModalidadeEmpreendimento, AnmPeriodoReferencia, DatGeracaoConjuntoDados e campos sem uso (CEP, subestação, CNPJ da distribuidora)",
             "Sem informação; colunas, não linhas, são afetadas", n, n, 0)
    log_step(log, "usinas: população por município e ano",
             f"Junção por (cod_municipio, {POP_YEARS[1]}): população mais recente para taxas de estoque",
             f"Sem correspondência (município 'ignorado' ou fora do IBGE): {r['a_pop_sem_match']} ({100 * r['a_pop_sem_match'] / max(n, 1):.2f}%)", n, n, r["a_pop_sem_match"])

    out = s.select(
        "cod_empreendimento", "cod_municipio", "municipio", "uf", "regiao", "distribuidora", "classe_consumo",
        "subgrupo_tarifario", "modalidade", "fonte_geracao", "porte", "potencia_kw", "qtd_uc_credito", "tipo_pessoa",
        "dat_conexao", "ano_mes", "fabricante_modulo", "fabricante_inversor", "qtd_modulos", "area_arranjo_m2",
        "populacao", "flag_outlier_potencia", "classe_gd", "tem_tecnica",
    )
    out.repartition("uf").write.mode("overwrite").partitionBy("uf").parquet(f"{silver}/usinas")
    u.unpersist()
    return raw_n, n, r["a_pop_sem_match"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ufs", nargs="+")
    ap.add_argument("--anos", nargs="+")
    args = ap.parse_args()
    t0 = time.time()
    spark = (
        SparkSession.builder.master("local[*]")
        .config("spark.driver.memory", "6g")
        .config("spark.sql.shuffle.partitions", "128")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    pop_all = spark.read.parquet(str(BRONZE / "ibge" / "populacao_municipio_ano.parquet"))
    pop = pop_all.select(F.col("cod_municipio").alias("pop_cod"), F.col("ano").alias("pop_ano_ref"), F.col("populacao").cast("int").alias("populacao"))
    ibge_codes = pop_all.select(F.col("cod_municipio").alias("ibge_cod")).distinct()
    log = []

    req_raw, req_n, req_unmatched = process_requests(spark, args, log, pop, ibge_codes)
    pl_raw, pl_n, pl_unmatched = process_plants(spark, args, log, pop, ibge_codes)

    req = spark.read.parquet(str(SILVER / "pedidos"))
    pl = spark.read.parquet(str(SILVER / "usinas"))
    sig_req = {r[0] for r in req.select("distribuidora").distinct().collect()}
    sig_pl = {r[0] for r in pl.select("distribuidora").distinct().collect()}
    log_step(log, "distribuidoras com siglas diferentes entre pedidos e usinas",
             "Só trim + caixa alta; harmonização completa fica fora do escopo (comparar só por UF/município, não por distribuidora)",
             f"{len(sig_req)} siglas nos pedidos, {len(sig_pl)} nas usinas, {len(sig_req & sig_pl)} em comum", req_n, req_n, len(sig_req - sig_pl))

    LOG_PATH.parent.mkdir(exist_ok=True)
    with open(LOG_PATH, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=LOG_FIELDS)
        w.writeheader()
        w.writerows(log)

    months = {r[0] for r in pl.filter(F.col("ano_mes").between("2021-01", "2025-12")).select("ano_mes").distinct().collect()}
    ufs = {r[0] for r in req.select("uf").distinct().collect()} - {"ignorado"}
    print(f"pedidos: {req_raw} linhas brutas -> {req_n} pedidos; usinas: {pl_raw} -> {pl_n}")
    print(f"população sem match: pedidos {100 * req_unmatched / max(req_n, 1):.2f}%, usinas {100 * pl_unmatched / max(pl_n, 1):.2f}%")
    print(f"meses distintos 2021-01..2025-12 nas usinas: {len(months)}; UFs nos pedidos: {len(ufs)}; tempo {time.time() - t0:.0f}s")
    if not (args.ufs or args.anos):
        assert req_raw >= 5_000_000, req_raw
        assert len(months) >= 36, len(months)
        assert len(ufs) == 27, ufs
    spark.stop()


if __name__ == "__main__":
    main()
