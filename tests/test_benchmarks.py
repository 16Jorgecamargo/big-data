import sys

from benchmarks import run


def test_timeout_recorded():
    r = run.run_with_timeout(["sleep", "5"], timeout_s=1)
    assert r["tempo_s"] == "falha_timeout"


def test_oom_recorded():
    r = run.run_with_timeout([sys.executable, "-c", "raise MemoryError()"])
    assert r["tempo_s"] == "falha_memoria"


def test_result_lines_parsed():
    r = run.run_with_timeout([sys.executable, "-c", "print('RESULT {\"tempo_s\": 1.5, \"linhas_resultado\": 3}')"])
    assert isinstance(r["tempo_s"], float) and r["results"] == [{"tempo_s": 1.5, "linhas_resultado": 3}]


def test_failed_run_becomes_row():
    rows = run.subprocess_rows({"experimento": "E1", "repeticao": 1}, [sys.executable, "-c", "import sys; sys.exit(3)"])
    assert rows[0]["tempo_s"] == "falha_erro" and rows[0]["experimento"] == "E1"


def test_columns_fixed_order(tmp_path):
    out = tmp_path / "r.csv"
    run.append_rows(out, [{"tempo_s": 1, "experimento": "E1", "extra": "x"}])
    assert out.read_text().splitlines()[0].split(",") == run.COLUMNS
    assert run.COLUMNS[:7] == ["experimento", "tecnologia", "formato", "fracao_dados", "executores", "repeticao", "tempo_s"]


def test_resume_skips_done(tmp_path, monkeypatch):
    out = tmp_path / "r.csv"
    base = {"experimento": "E6", "tecnologia": "pyspark_cluster", "formato": "parquet_plano", "fracao_dados": "silver", "executores": 4}
    run.append_rows(out, [{**base, "repeticao": r, "tempo_s": 1.0} for r in (0, 1)])
    calls = []
    monkeypatch.setattr(run, "SUBPROCESS_EXPERIMENTS", {"E6": lambda a: iter([(base, ["true"])])})
    monkeypatch.setattr(run, "subprocess_rows", lambda b, c: calls.append(b["repeticao"]) or [{**b, "tempo_s": 2.0}])
    monkeypatch.setattr(run, "write_hardware", lambda: None)
    run.main(["E6", "--reps", "2", "--out", str(out)])
    assert calls == [2]
    assert {("E6", "pyspark_cluster", "parquet_plano", "silver", "4", "", "2")} <= run.done_keys(out)


def test_observacao_local_stand_in():
    assert run.observacao_for("postgresql://u:p@localhost:5434/gd") == "local_stand_in"
    assert run.observacao_for("postgresql://u:p@aws-0-us-east-2.pooler.supabase.com:5432/postgres") == ""


def test_summary_excludes_cold(tmp_path):
    out = tmp_path / "r.csv"
    base = {"experimento": "E2", "tecnologia": "t", "formato": "csv", "fracao_dados": "1.0", "executores": 4}
    run.append_rows(out, [{**base, "repeticao": 0, "tempo_s": 100}, *[{**base, "repeticao": i, "tempo_s": t} for i, t in ((1, 2), (2, 4), (3, "falha_timeout"))]])
    s = run.summary(out, tmp_path / "s.csv")[0]
    assert (s["n"], s["mediana_s"], s["fria_s"], s["falhas"]) == (2, 3.0, "100", "falha_timeout")


def test_agg_same_result_pandas_and_spark(spark, tmp_path, monkeypatch, capsys):
    import json
    from types import SimpleNamespace

    from benchmarks import jobs

    lines = ['"NomUF";"DatSolicitacao";"MdaPotencia"', '"PARANA";"2022-05-10";"9,40"', '"PARANA";"2022-08-10";"8,00"', '"ACRE";"2023-01-02";"1,5"']
    d = tmp_path / "pedidos" / "csv" / "fracao=0.1"
    d.mkdir(parents=True)
    (d / "part-0.csv").write_text("\n".join(lines) + "\n")
    monkeypatch.setattr(jobs, "LOCAL_BENCH", tmp_path)
    # o teto de memória valeria para o processo do pytest inteiro
    monkeypatch.setattr(jobs.resource, "setrlimit", lambda *a: None)
    jobs.agg_pandas(SimpleNamespace(fracao=0.1))
    out = json.loads(capsys.readouterr().out.split("RESULT ", 1)[1])
    df = spark.read.option("header", True).option("sep", ";").csv(str(d))
    rows = {(r.NomUF, r.ano): (r.pedidos, round(r.potencia_kw, 6)) for r in jobs.agg_spark(df).collect()}
    assert out["linhas_resultado"] == len(rows) == 2
    assert rows[("PARANA", "2022")] == (2, 17.4)
