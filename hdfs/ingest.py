import argparse
import csv
import hashlib
import json
import re
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "bronze" / "raw"
POP = ROOT / "data" / "bronze" / "ibge" / "populacao_municipio_ano.parquet"
META = ROOT / "reports" / "metadados_coleta.csv"
REPORT = ROOT / "reports" / "ingestao_bronze.csv"
MIN_LINES = 50_000_000
FIELDS = ["tema", "ano", "arquivo_origem", "hdfs", "url", "bytes", "linhas", "sha256", "data_ingestao"]


def tema_of(name):
    if name.startswith("empreendimento-gd-informacoes-tecnicas"):
        return "usinas_tecnicas_fv"
    if name.startswith("empreendimento-geracao-distribuida"):
        return "usinas"
    return "pedidos"


def file_stats(path):
    h, lines, size = hashlib.sha256(), 0, 0
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 22), b""):
            h.update(chunk)
            lines += chunk.count(b"\n")
            size += len(chunk)
    return h.hexdigest(), lines, size


def bronze_targets(raw_dir, snapshot_year):
    targets = []
    for csv_path in sorted(Path(raw_dir).glob("extracted/*/*.csv")):
        meta_file = Path(raw_dir) / f"{csv_path.parent.name}.meta.json"
        meta = json.loads(meta_file.read_text()) if meta_file.exists() else {}
        m = re.search(r"(20\d{2})", csv_path.name)
        ano = int(m.group(1)) if m else snapshot_year
        tema = tema_of(csv_path.name)
        sha, lines, size = file_stats(csv_path)
        targets.append({
            "tema": tema, "ano": ano, "local": str(csv_path), "arquivo_origem": csv_path.name,
            "hdfs": f"/datalake/bronze/{tema}/ano={ano}/{csv_path.name}", "url": meta.get("url"),
            "bytes": size, "linhas": lines - 1, "sha256": sha,  # -1 do cabeçalho
        })
    return targets


def plan_uploads(targets, hdfs_sha):
    return [t for t in targets if hdfs_sha(t["hdfs"]) != t["sha256"]]


def hdfs(*args, check=True):
    return subprocess.run(["hdfs", "dfs", *args], capture_output=True, text=True, check=check)


def hdfs_sha(path):
    r = hdfs("-cat", f"{path}.ingestao.json", check=False)
    return json.loads(r.stdout)["sha256"] if r.returncode == 0 else None


def snapshot_year():
    with open(META, encoding="utf-8") as f:
        dates = [r["data_geracao_fonte"] for r in csv.DictReader(f) if r.get("data_geracao_fonte")]
    return int(max(dates)[:4])


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", default=str(RAW))
    args = ap.parse_args(argv)
    raw = Path(args.raw)
    if not raw.is_dir():
        sys.exit(f"pasta de dados brutos não encontrada: {raw} (rode src/coleta.py antes)")

    targets = bronze_targets(raw, snapshot_year())
    total = sum(t["linhas"] for t in targets)
    print(f"{len(targets)} arquivos, {total:,} linhas")
    assert total >= MIN_LINES, f"base com {total:,} linhas, a Parte 2 pede pelo menos {MIN_LINES:,}"

    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    todo = plan_uploads(targets, hdfs_sha)
    for t in targets:
        t["data_ingestao"] = now if t in todo else None
    with tempfile.TemporaryDirectory() as tmp:
        for t in todo:
            # bronze guarda um snapshot só: arquivo com hash diferente substitui o antigo
            hdfs("-mkdir", "-p", str(Path(t["hdfs"]).parent))
            hdfs("-put", "-f", t["local"], t["hdfs"])
            side = Path(tmp) / "side.json"
            side.write_text(json.dumps({k: t[k] for k in FIELDS}, ensure_ascii=False))
            hdfs("-put", "-f", str(side), f"{t['hdfs']}.ingestao.json")
            print(f"enviado {t['hdfs']}", flush=True)
    for t in targets:
        if t["data_ingestao"] is None:
            t["data_ingestao"] = json.loads(hdfs("-cat", f"{t['hdfs']}.ingestao.json").stdout)["data_ingestao"]

    pop_dst = f"/datalake/bronze/ibge/ano={snapshot_year()}/{POP.name}"
    hdfs("-mkdir", "-p", str(Path(pop_dst).parent))
    hdfs("-put", "-f", str(POP), pop_dst)

    with open(REPORT, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
        w.writeheader()
        w.writerows(targets)
    print(f"{len(todo)} enviados, {len(targets) - len(todo)} já estavam no HDFS")


if __name__ == "__main__":
    main()
