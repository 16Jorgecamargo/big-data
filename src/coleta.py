import time
from pathlib import Path

import requests
from charset_normalizer import from_bytes

CKAN_URL = "https://dadosabertos.aneel.gov.br/api/3/action/package_show"


def with_retry(fn, attempts: int = 5, base_delay: float = 2.0):
    for i in range(attempts):
        try:
            return fn()
        except Exception:
            if i == attempts - 1:
                raise
            time.sleep(base_delay * 2**i)


def download(url: str, dest: Path, expected_size: int | None) -> str:
    if dest.exists():
        if expected_size is None or dest.stat().st_size == expected_size:
            return "skipped"

    # .part evita deixar arquivo truncado com o nome final se a conexão cair
    part = dest.with_suffix(dest.suffix + ".part")
    part.unlink(missing_ok=True)
    with requests.get(url, stream=True, timeout=60) as resp:
        resp.raise_for_status()
        with part.open("wb") as f:
            for chunk in resp.iter_content(chunk_size=1 << 20):
                f.write(chunk)
    part.replace(dest)
    return "ok"


def sniff_csv(path: Path) -> tuple[str, str]:
    with path.open("rb") as f:
        raw = f.read(1_000_000)
    match = from_bytes(raw).best()
    # latin-1 nunca falha ao decodificar, então serve de padrão
    encoding = "utf-8" if match and match.encoding in ("ascii", "utf_8") else "latin-1"

    header = raw.split(b"\n", 1)[0]
    sep = max((b";", b",", b"\t"), key=header.count).decode()
    return encoding, sep


def resource_urls(package: str) -> list[dict]:
    def fetch():
        resp = requests.get(CKAN_URL, params={"id": package}, timeout=60)
        resp.raise_for_status()
        return resp.json()["result"]["resources"]

    resources = with_retry(fetch)
    return [
        {
            "name": r["name"],
            "url": r["url"],
            "format": r["format"],
            "size": r.get("size"),
        }
        for r in resources
        if r["format"] in ("ZIP", "CSV")
    ]
