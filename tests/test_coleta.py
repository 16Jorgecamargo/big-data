from pathlib import Path

import pandas as pd
import pytest
import requests
from pyspark.sql.types import StringType

from src.coleta import csv_to_bronze, fill_population, download, resource_urls, sniff_csv, with_retry

FIX = Path(__file__).parent / "fixtures"


class FakeResponse:
    def __init__(self, chunks=(), payload=None):
        self._chunks = chunks
        self._payload = payload

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def iter_content(self, chunk_size=None):
        return iter(self._chunks)

    def raise_for_status(self):
        pass

    def json(self):
        return self._payload


def test_with_retry_succeeds_after_failures():
    calls = []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise OSError("falha")
        return "ok"

    assert with_retry(flaky, attempts=5, base_delay=0) == "ok"
    assert len(calls) == 3


def test_with_retry_reraises():
    def always_fails():
        raise OSError("falha")

    with pytest.raises(OSError):
        with_retry(always_fails, attempts=2, base_delay=0)


def test_download_skips_complete(tmp_path, monkeypatch):
    dest = tmp_path / "dados.csv"
    dest.write_bytes(b"0123456789")

    def no_http(*args, **kwargs):
        raise AssertionError("não deveria fazer HTTP")

    monkeypatch.setattr(requests, "get", no_http)

    assert download("http://x/dados.csv", dest, expected_size=10) == "skipped"


def test_download_removes_stale_part(tmp_path, monkeypatch):
    dest = tmp_path / "dados.csv"
    part = tmp_path / "dados.csv.part"
    part.write_bytes(b"lixo antigo")
    monkeypatch.setattr(
        requests, "get", lambda *a, **k: FakeResponse([b"abc"])
    )

    assert download("http://x/dados.csv", dest, expected_size=None) == "ok"
    assert dest.read_bytes() == b"abc"
    assert not part.exists()


def test_sniff_latin1_semicolon():
    assert sniff_csv(FIX / "sample_latin1.csv") == ("latin-1", ";")


def test_sniff_utf8_comma():
    assert sniff_csv(FIX / "sample_utf8.csv") == ("utf-8", ",")


def test_resource_urls_keeps_only_zip_csv_and_pdf(monkeypatch):
    payload = {
        "result": {
            "resources": [
                {"name": "a", "url": "u1", "format": "CSV", "size": 10},
                {"name": "b", "url": "u2", "format": "PARQUET", "size": 20},
                {"name": "c", "url": "u3", "format": "ZIP", "size": None},
                {"name": "d", "url": "u4", "format": "PDF", "size": 5},
            ]
        }
    }
    monkeypatch.setattr(
        requests, "get", lambda *a, **k: FakeResponse(payload=payload)
    )

    assert resource_urls("pacote") == [
        {"name": "a", "url": "u1", "format": "CSV", "size": 10},
        {"name": "c", "url": "u3", "format": "ZIP", "size": None},
        {"name": "d", "url": "u4", "format": "PDF", "size": 5},
    ]


def test_resource_urls_size_int_and_format_case(monkeypatch):
    payload = {
        "result": {
            "resources": [
                {"name": "a", "url": "u1", "format": "zip", "size": "10"},
                {"name": "b", "url": "u2", "format": "Csv", "size": ""},
            ]
        }
    }
    monkeypatch.setattr(
        requests, "get", lambda *a, **k: FakeResponse(payload=payload)
    )

    assert [r["size"] for r in resource_urls("pacote")] == [10, None]


def test_csv_to_bronze_keeps_strings(spark, tmp_path):
    cols = ["DatGeracaoConjuntoDados", "DatSolicitacao", "MdaPotencia", "NomUF"]
    cols += [f"Extra{i}" for i in range(17)]
    ufs = ["SÃO PAULO", "PARÁ", "ACRE", "SÃO PAULO", "XX"]
    lines = [";".join(cols)]
    for uf in ufs:
        lines.append(";".join(["2024-01-31", "2022-03-01", '"5,4"', uf] + ["x"] * 17))
    csv = tmp_path / "in.csv"
    csv.write_text("\n".join(lines), encoding="latin-1")
    out = tmp_path / "out"

    info = csv_to_bronze(spark, csv, out, "latin-1", ";", ["ano", "uf"])

    # sem isso o Spark infere ano=2022 como int
    spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
    df = spark.read.parquet(str(out))
    assert all(f.dataType == StringType() for f in df.schema.fields)
    assert df.count() == 5
    assert (out / "ano=2022").is_dir()
    assert (out / "ano=2022" / "uf=SP").is_dir()
    assert (out / "ano=2022" / "uf=desconhecido").is_dir()
    assert df.filter("MdaPotencia = '5,4'").count() == 5
    assert info["linhas"] == 5 and info["colunas"] == 21
    assert len(info["hash_colunas"]) == 12


def test_fill_population_interpolates():
    df = pd.DataFrame({
        "cod_municipio": ["1100015", "1100015"],
        "ano": [2021, 2023],
        "populacao": [100, 120],
        "fonte": ["estimativa", "estimativa"],
    })
    out = fill_population(df, [2021, 2022, 2023, 2024]).set_index("ano")
    assert out["populacao"].to_dict() == {2021: 100, 2022: 110, 2023: 120, 2024: 120}
    assert out["fonte"].to_dict() == {
        2021: "estimativa", 2022: "interpolado", 2023: "estimativa", 2024: "interpolado",
    }
