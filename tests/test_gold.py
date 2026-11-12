from datetime import date

import pytest

from src.gold import build_dim_tempo, build_fato_pedidos, build_fato_usinas, load_postgres, pg_settings


def test_fato_pedidos_counts_and_drops(spark):
    rows = [
        # cod, distrib, situacao, modalidade, classe, dat_solic, potencia, dias, atrasado, ambiguo, janela
        ("1", "A", "S1", "M", "micro", date(2022, 1, 10), 5.0, 10, True, False, True),
        ("1", "A", "S1", "M", "micro", date(2022, 1, 20), 3.0, None, None, False, True),
        ("1", "A", "S1", "M", "micro", date(2022, 2, 1), 2.0, 4, False, False, True),
        ("1", "A", "S1", "M", "micro", date(2022, 2, 2), 9.0, 1, False, True, True),
        ("1", "A", "S1", "M", "micro", None, 9.0, 1, False, False, False),
        ("2", "B", "S1", "M", "mini", date(2022, 2, 3), 1.0, 6, True, False, True),
    ]
    cols = ["cod_municipio", "distribuidora", "situacao", "modalidade", "classe_gd",
            "dat_solicitacao", "potencia_kw", "dias_ate_conexao", "atrasado", "protocolo_ambiguo", "dentro_da_janela"]
    out = {(r.id_tempo, r.cod_municipio): r for r in build_fato_pedidos(spark.createDataFrame(rows, cols)).collect()}
    assert sum(r.qtd_pedidos for r in out.values()) == 4
    jan = out[(202201, "1")]
    assert (jan.qtd_pedidos, jan.qtd_atrasados, jan.soma_dias_ate_conexao, jan.qtd_com_dias) == (2, 1, 10, 1)
    assert jan.soma_potencia_kw == 8.0
    assert out[(202202, "1")].qtd_pedidos == 1


def test_dim_tempo(spark):
    rows = build_dim_tempo("2022-12", "2023-02").orderBy("id_tempo").collect()
    assert [r.id_tempo for r in rows] == [202212, 202301, 202302]
    assert [r.pos_lei_14300 for r in rows] == [False, True, True]
    assert rows[0].nome_mes == "Dezembro" and rows[0].trimestre == 4


def test_fato_usinas_without_date_goes_to_minus_one(spark):
    rows = [
        ("1", "A", "RES", "M", "SOLAR", "MICRO", date(2022, 1, 5), 5.0, 2),
        ("1", "A", "RES", "M", "SOLAR", "MICRO", date(2022, 1, 9), 3.0, 1),
        ("1", "A", "RES", "M", "SOLAR", "MICRO", None, 4.0, 1),
    ]
    cols = ["cod_municipio", "distribuidora", "classe_consumo", "modalidade", "fonte_geracao", "porte",
            "dat_conexao", "potencia_kw", "qtd_uc_credito"]
    out = {r.id_tempo: r for r in build_fato_usinas(spark.createDataFrame(rows, cols)).collect()}
    assert out[202201].qtd_usinas == 2 and out[202201].soma_potencia_kw == 8.0 and out[202201].qtd_uc_credito == 3
    assert out[-1].qtd_usinas == 1


def test_pg_settings_sem_senha_retorna_none(tmp_path):
    env = tmp_path / ".env"
    env.write_text("PG_HOST=localhost\nPG_PORT=5433\nPG_DB=gd\nPG_USER=gd_user\n")
    assert pg_settings(env) is None


def test_load_postgres_sem_servidor_pede_docker_compose(tmp_path):
    settings = {"host": "localhost", "port": 1, "dbname": "gd", "user": "gd_user", "password": "x"}
    with pytest.raises(SystemExit) as exc:
        load_postgres(settings, tmp_path)
    assert "docker compose up -d" in str(exc.value)
