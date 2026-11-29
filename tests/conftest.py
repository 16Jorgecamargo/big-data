import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def serving_dir(tmp_path):
    # recorte mínimo e coerente (FKs batem) para testar as cargas sem o cluster
    from datetime import date

    import pyarrow as pa
    import pyarrow.parquet as pq

    na = "não informado"
    tables = {
        "dim_tempo": [{"sk_tempo": -1, "data": None, "ano": None, "mes": None, "trimestre": None, "nome_mes": na, "ano_mes": na, "pos_lei_14300": None},
                      {"sk_tempo": 20240105, "data": date(2024, 1, 5), "ano": 2024, "mes": 1, "trimestre": 1, "nome_mes": "janeiro", "ano_mes": "2024-01", "pos_lei_14300": True},
                      {"sk_tempo": 20220301, "data": date(2022, 3, 1), "ano": 2022, "mes": 3, "trimestre": 1, "nome_mes": "março", "ano_mes": "2022-03", "pos_lei_14300": False}],
        "dim_municipio": [{"cod_ibge": na, "nome": na, "uf": na, "regiao": na, "lat": None, "lon": None, "sk_municipio": -1},
                          {"cod_ibge": "4106902", "nome": "Curitiba", "uf": "PR", "regiao": "Sul", "lat": -25.4, "lon": -49.3, "sk_municipio": 1}],
        "dim_distribuidora": [{"sigla": na, "sk_distribuidora": -1}, {"sigla": "COPEL", "sk_distribuidora": 1}],
        "dim_classe_consumo": [{"classe_consumo": na, "subgrupo_tarifario": na, "sk_classe": -1}, {"classe_consumo": "Residencial", "subgrupo_tarifario": "B1", "sk_classe": 1}],
        "dim_geracao": [{"fonte_geracao": na, "porte": na, "classe_gd": na, "sk_geracao": -1}, {"fonte_geracao": "Radiação solar", "porte": "Microgeracao", "classe_gd": "micro", "sk_geracao": 1}],
        "dim_modalidade": [{"modalidade": na, "sk_modalidade": -1}, {"modalidade": "Geracao na propria UC", "sk_modalidade": 1}],
        "dim_situacao": [{"situacao": na, "status": na, "motivo_situacao": na, "necessidade_obras": na, "sk_situacao": -1},
                         {"situacao": "Conectado", "status": "Concluído", "motivo_situacao": "Aprovado", "necessidade_obras": "Não", "sk_situacao": 1}],
        "populacao_municipio_ano": [{"sk_municipio": 1, "ano": 2024, "populacao": 1_800_000}, {"sk_municipio": 1, "ano": 2025, "populacao": 1_810_000}],
        "fato_usina": [{"sk_tempo": 20240105, "id_usina": "GD.PR.1", "sk_municipio": 1, "sk_distribuidora": 1, "sk_classe": 1, "sk_geracao": 1, "sk_modalidade": 1,
                        "tipo_pessoa": "PF", "potencia_kw": 5.5, "qtd_uc_recebe_credito": 1, "qtd_usinas": 1}],
        "fato_pedido": [{"id_pedido": "COPEL|1", "sk_tempo": 20220301, "sk_tempo_conexao": -1, "sk_municipio": 1, "sk_distribuidora": 1, "sk_geracao": 1, "sk_modalidade": 1,
                         "sk_situacao": 1, "potencia_kw": 7.0, "dias_ate_conexao": 30, "atrasado": False, "dentro_da_janela": True, "qtd_pedidos": 1}],
        "agg_usinas_mes_uf": [{"ano_mes": "2024-01", "uf": "PR", "regiao": "Sul", "qtd_usinas": 1, "potencia_kw": 5.5}],
        "agg_potencia_per_capita_uf_ano": [{"ano": 2024, "uf": "PR", "potencia_acumulada_kw": 5.5, "populacao": 1_800_000, "kw_por_100k_hab": 0.3}],
        "agg_prazo_distribuidora": [{"uf": "PR", "sigla": "COPEL", "qtd_pedidos": 1, "mediana_dias": 30.0, "taxa_atraso": 0.0}],
    }
    for name, rows in tables.items():
        (tmp_path / name).mkdir()
        pq.write_table(pa.Table.from_pylist(rows), tmp_path / name / "part-0.parquet")
    return tmp_path
