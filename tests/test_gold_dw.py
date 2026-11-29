from datetime import date

from pyspark.sql import functions as F

from spark.gold import build_dim, build_dim_tempo


def test_build_dim_reserves_minus_one(spark):
    df = spark.createDataFrame([("SOLAR", "micro"), (None, "mini")], "fonte string, porte string")
    rows = {r.sk: (r.fonte, r.porte) for r in build_dim(df, ["fonte", "porte"], "sk").collect()}
    assert rows[-1] == ("não informado", "não informado")
    assert ("SOLAR", "micro") in rows.values()
    assert ("não informado", "mini") in rows.values()


def test_build_dim_keys_deterministic(spark):
    vals = [("C",), ("A",), ("B",), ("A",)]
    a = {r.v: r.sk for r in build_dim(spark.createDataFrame(vals, "v string"), ["v"], "sk").collect()}
    b = {r.v: r.sk for r in build_dim(spark.createDataFrame(list(reversed(vals)), "v string").repartition(3), ["v"], "sk").collect()}
    assert a == b
    assert (a["A"], a["B"], a["C"]) == (1, 2, 3)


def test_dim_tempo_daily_and_post_law(spark):
    rows = {r.sk_tempo: r for r in build_dim_tempo(spark, date(2023, 1, 6), date(2023, 1, 7)).collect()}
    assert rows[20230106].pos_lei_14300 is False
    assert rows[20230107].pos_lei_14300 is True
    assert (rows[20230107].ano, rows[20230107].mes, rows[20230107].trimestre, rows[20230107].ano_mes) == (2023, 1, 1, "2023-01")
    assert rows[-1].data is None


def make_silver(spark):
    from spark.gold import build_dim, build_dim_tempo
    usinas = spark.createDataFrame([
        ("U1", "4106902", "COPEL", "RESIDENCIAL", "B1", "GD1", "SOLAR", "micro", 5.0, 1, "PF", date(2024, 3, 1), "micro"),
        ("U2", "4106902", "COPEL", "COMERCIAL", "B3", "GD1", "SOLAR", "mini", 100.0, 2, "PJ", date(2024, 5, 2), "mini"),
        ("U3", "ignorado", None, None, None, None, None, None, 2.0, None, None, None, "micro"),
    ], "cod_empreendimento string, cod_municipio string, distribuidora string, classe_consumo string, subgrupo_tarifario string, "
       "modalidade string, fonte_geracao string, porte string, potencia_kw double, qtd_uc_credito int, tipo_pessoa string, dat_conexao date, classe_gd string")
    pedidos = spark.createDataFrame([
        ("P1", "4106902", "COPEL", "SOLAR", "GD1", 5.0, date(2022, 3, 1), date(2022, 4, 1), "OK", "Conectado", None, "Não", 31, False, False, "micro", True),
        ("P2", "4106902", "COPEL", "SOLAR", "GD1", 5.0, date(2022, 3, 1), None, "OK", "Conectado", None, "Não", None, None, True, "micro", True),
    ], "num_protocolo string, cod_municipio string, distribuidora string, fonte_geracao string, modalidade string, potencia_kw double, "
       "dat_solicitacao date, dat_conexao date, situacao string, status string, motivo_situacao string, necessidade_obras string, "
       "dias_ate_conexao int, atrasado boolean, protocolo_ambiguo boolean, classe_gd string, dentro_da_janela boolean")
    mun = spark.createDataFrame([("4106902", "Curitiba", "PR", "Sul", 0.0, 0.0, 1)], "cod_ibge string, nome string, uf string, regiao string, lat double, lon double, sk_municipio int")
    dims = {
        "dim_tempo": build_dim_tempo(spark, date(2022, 1, 1), date(2024, 12, 31)),
        "dim_municipio": mun,
        "dim_distribuidora": build_dim(usinas.select(F.col("distribuidora").alias("sigla")), ["sigla"], "sk_distribuidora"),
        "dim_geracao": build_dim(usinas.selectExpr("fonte_geracao", "porte", "'micro' as classe_gd").unionByName(
            usinas.selectExpr("fonte_geracao", "porte", "'mini' as classe_gd")).unionByName(
            pedidos.selectExpr("fonte_geracao", "cast(null as string) porte", "'micro' classe_gd")), ["fonte_geracao", "porte", "classe_gd"], "sk_geracao"),
        "dim_modalidade": build_dim(usinas.select("modalidade"), ["modalidade"], "sk_modalidade"),
        "dim_classe_consumo": build_dim(usinas, ["classe_consumo", "subgrupo_tarifario"], "sk_classe"),
        "dim_situacao": build_dim(pedidos, ["situacao", "status", "motivo_situacao", "necessidade_obras"], "sk_situacao"),
    }
    return usinas, pedidos, dims


def test_fato_usina_one_row_per_usina(spark):
    from spark.gold import build_facts
    usinas, pedidos, dims = make_silver(spark)
    fu, _ = build_facts(usinas, pedidos, dims)
    rows = {r.id_usina: r for r in fu.collect()}
    assert len(rows) == 3 and sum(r.potencia_kw for r in rows.values()) == 107.0
    assert rows["U1"].sk_tempo == 20240301 and rows["U3"].sk_tempo == -1 and rows["U3"].sk_municipio == -1


def test_fato_pedido_drops_ambiguous(spark):
    from spark.gold import build_facts
    usinas, pedidos, dims = make_silver(spark)
    _, fp = build_facts(usinas, pedidos, dims)
    [r] = fp.collect()
    assert (r.id_pedido, r.sk_tempo_conexao, r.dias_ate_conexao, r.dentro_da_janela) == ("COPEL|P1", 20220401, 31, True)


def test_no_orphan_keys(spark):
    from spark.gold import build_facts
    usinas, pedidos, dims = make_silver(spark)
    fu, fp = build_facts(usinas, pedidos, dims)
    pairs = [(fu, "dim_tempo", "sk_tempo"), (fu, "dim_municipio", "sk_municipio"), (fu, "dim_classe_consumo", "sk_classe"),
             (fu, "dim_geracao", "sk_geracao"), (fp, "dim_situacao", "sk_situacao"), (fp, "dim_distribuidora", "sk_distribuidora")]
    mun = dims["dim_municipio"].unionByName(spark.createDataFrame([("x", "x", "x", "x", None, None, -1)], dims["dim_municipio"].schema))
    for fact, dim, key in pairs:
        d = mun if dim == "dim_municipio" else dims[dim]
        assert fact.join(d, key, "left_anti").count() == 0, dim


def test_per_capita_aggregate(spark):
    from spark.gold import build_aggregates
    t = build_dim_tempo(spark, date(2024, 1, 1), date(2024, 1, 31))
    m = spark.createDataFrame([(1, "PR", "Sul")], "sk_municipio int, uf string, regiao string")
    d = spark.createDataFrame([(1, "COPEL")], "sk_distribuidora int, sigla string")
    fu = spark.createDataFrame([(20240110, 1, 50000.0, 1)], "sk_tempo int, sk_municipio int, potencia_kw double, qtd_usinas int")
    fp = spark.createDataFrame([(1, 1, 10, True, 1, True)], "sk_municipio int, sk_distribuidora int, dias_ate_conexao int, atrasado boolean, qtd_pedidos int, dentro_da_janela boolean")
    pop = spark.createDataFrame([(1, 2024, 500000)], "sk_municipio int, ano int, populacao int")
    aggs = build_aggregates(fu, fp, {"dim_tempo": t, "dim_municipio": m, "dim_distribuidora": d}, pop)
    [r] = aggs["agg_potencia_per_capita_uf_ano"].filter("ano = 2024").collect()
    assert r.kw_por_100k_hab == 10000.0
