from pathlib import Path

import pytest
import requests

from src.coleta import download, resource_urls, sniff_csv, with_retry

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


def test_resource_urls_keeps_only_zip_and_csv(monkeypatch):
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
    ]
