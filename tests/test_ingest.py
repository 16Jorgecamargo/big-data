import json

import pytest

from hdfs.ingest import bronze_targets, main, plan_uploads


def make_raw(tmp_path, name, content="a;b\n1;2\n3;4\n"):
    stem = name.removesuffix(".csv")
    d = tmp_path / "raw" / "extracted" / stem
    d.mkdir(parents=True)
    (d / name).write_text(content, encoding="utf-8")
    (tmp_path / "raw" / f"{stem}.meta.json").write_text(json.dumps({"url": f"http://x/{stem}.zip", "data_geracao_fonte": "2026-11-10"}))
    return tmp_path / "raw"


def test_targets_use_year_from_name(tmp_path):
    raw = make_raw(tmp_path, "pedidos-2022-norte.csv")
    [t] = bronze_targets(raw, 2026)
    assert t["hdfs"] == "/datalake/bronze/pedidos/ano=2022/pedidos-2022-norte.csv"
    assert (t["tema"], t["ano"], t["linhas"]) == ("pedidos", 2022, 2)


def test_targets_fallback_snapshot_year(tmp_path):
    raw = make_raw(tmp_path, "empreendimento-geracao-distribuida.csv")
    [t] = bronze_targets(raw, 2026)
    assert t["hdfs"] == "/datalake/bronze/usinas/ano=2026/empreendimento-geracao-distribuida.csv"
    assert t["url"] == "http://x/empreendimento-geracao-distribuida.zip"


def test_missing_raw_dir_exits():
    with pytest.raises(SystemExit) as e:
        main(["--raw", "/nope"])
    assert "/nope" in str(e.value)


def test_skip_when_same_sha(tmp_path):
    targets = bronze_targets(make_raw(tmp_path, "pedidos-2022-norte.csv"), 2026)
    assert plan_uploads(targets, lambda path: targets[0]["sha256"]) == []
    assert plan_uploads(targets, lambda path: None) == targets
