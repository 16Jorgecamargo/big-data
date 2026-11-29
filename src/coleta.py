import argparse
import csv
import hashlib
import json
import time
import zipfile
from datetime import datetime
from pathlib import Path
from urllib.parse import unquote, urlparse

import geobr
import geopandas as gpd
import pandas as pd
import requests
from charset_normalizer import from_bytes
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CKAN_URL = "https://dadosabertos.aneel.gov.br/api/3/action/package_show"
ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "bronze" / "raw"
BRONZE = ROOT / "data" / "bronze"
SIDRA = "https://servicodados.ibge.gov.br/api/v3/agregados"
POP_YEARS = list(range(2021, 2026))
META_FIELDS = [
    "arquivo", "url", "baixado_em", "data_geracao_fonte", "linhas", "colunas",
    "hash_colunas", "bytes_zip", "bytes_csv", "bytes_parquet", "encoding",
    "separador", "status",
]

UF_NAME_TO_SIGLA = {
    "ACRE": "AC", "ALAGOAS": "AL", "AMAPA": "AP", "AMAZONAS": "AM",
    "BAHIA": "BA", "CEARA": "CE", "DISTRITO FEDERAL": "DF",
    "ESPIRITO SANTO": "ES", "GOIAS": "GO", "MARANHAO": "MA",
    "MATO GROSSO": "MT", "MATO GROSSO DO SUL": "MS", "MINAS GERAIS": "MG",
    "PARA": "PA", "PARAIBA": "PB", "PARANA": "PR", "PERNAMBUCO": "PE",
    "PIAUI": "PI", "RIO DE JANEIRO": "RJ", "RIO GRANDE DO NORTE": "RN",
    "RIO GRANDE DO SUL": "RS", "RONDONIA": "RO", "RORAIMA": "RR",
    "SANTA CATARINA": "SC", "SAO PAULO": "SP", "SERGIPE": "SE",
    "TOCANTINS": "TO",
}

# nome do zip -> (pasta na bronze, colunas de partição); None = todos os zips do pacote
PACKAGES = {
    "pedidos": (
        "atendimento-mmgd-mini-e-micro-geracao-distribuida",
        {None: ("pedidos", ["ano", "uf"])},
    ),
    "usinas": (
        "relacao-de-empreendimentos-de-geracao-distribuida",
        {
            "empreendimento-geracao-distribuida.zip": ("usinas", ["uf"]),
            "empreendimento-gd-informacoes-tecnicas-fotovoltaica.zip": (
                "usinas_tecnicas_fv",
                [],
            ),
        },
    ),
}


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
            "size": int(r["size"]) if r.get("size") else None,
        }
        for r in resources
        if r["format"].upper() in ("ZIP", "CSV", "PDF")
    ]


def uf_and_year(header):
    # translate tira os acentos; Spark não tem unaccent nativo
    uf_source = "NomUF" if "NomUF" in header else "SigUF"
    uf_key = F.translate(
        F.upper(F.trim(F.col(uf_source))), "ÁÀÂÃÉÊÍÓÔÕÚÇ", "AAAAEEIOOOUC"
    )
    if uf_source == "NomUF":
        mapping = F.create_map(*[F.lit(x) for kv in UF_NAME_TO_SIGLA.items() for x in kv])
        uf = F.coalesce(mapping[uf_key], F.lit("desconhecido"))
    else:
        uf = F.coalesce(F.when(F.trim(F.col("SigUF")) != "", F.upper(F.trim(F.col("SigUF")))), F.lit("desconhecido"))
    year = F.substring(F.col("DatSolicitacao"), 1, 4) if "DatSolicitacao" in header else F.lit("")
    year = F.when(year.rlike("^[0-9]{4}$"), year).otherwise(F.lit("desconhecido"))

    return uf, year


def csv_to_bronze(spark, csv_path, out_dir, encoding, sep, partition_cols):
    df = spark.read.csv(
        str(csv_path),
        header=True,
        inferSchema=False,
        sep=sep,
        encoding="ISO-8859-1" if encoding == "latin-1" else encoding,
        quote='"',
        multiLine=False,
    )
    header = df.columns

    uf, year = uf_and_year(header)

    if "ano" in partition_cols:
        df = df.withColumn("ano", year)
    if "uf" in partition_cols:
        df = df.withColumn("uf", uf)

    # conta antes de escrever sem reler o CSV de novo
    df = df.persist()
    rows = df.count()
    first = df.select(F.first("DatGeracaoConjuntoDados")).first()[0] if "DatGeracaoConjuntoDados" in header else None

    # dynamic: as 5 regiões gravam na mesma pasta sem apagar umas às outras
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    writer = df.write.mode("overwrite")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.parquet(str(out_dir))
    df.unpersist()

    return {
        "linhas": rows,
        "colunas": len(header),
        "hash_colunas": hashlib.sha1("|".join(header).encode()).hexdigest()[:12],
        "data_geracao_fonte": first,
    }


def fill_population(df, years):
    parts = []
    for code, g in df.groupby("cod_municipio"):
        g = g.set_index("ano")
        full = g.reindex(years)
        full["cod_municipio"] = code
        # limit_direction both repete o valor mais próximo nas pontas
        full["populacao"] = (
            full["populacao"].astype(float).interpolate(limit_direction="both").round().astype(int)
        )
        full["fonte"] = full["fonte"].fillna("interpolado")
        parts.append(full.rename_axis("ano").reset_index())
    return pd.concat(parts, ignore_index=True)[["cod_municipio", "ano", "populacao", "fonte"]]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--only", action="append", choices=["pedidos", "usinas", "ibge", "geo"])
    args = parser.parse_args()
    selected = args.only or ["pedidos", "usinas", "ibge", "geo"]

    RAW.mkdir(parents=True, exist_ok=True)
    spark = None
    for key in ("pedidos", "usinas"):
        if key not in selected:
            continue
        package, layout = PACKAGES[key]
        for res in resource_urls(package):
            file_name = Path(unquote(urlparse(res["url"]).path)).name
            if res["format"].upper() == "PDF":
                docs_dir = RAW / "docs"
                docs_dir.mkdir(exist_ok=True)
                try:
                    status = with_retry(lambda: download(res["url"], docs_dir / file_name, res["size"]))
                    print(f"{file_name}: download {status}", flush=True)
                except Exception as exc:
                    # dicionário em PDF é só documentação, não pode derrubar a coleta
                    print(f"AVISO: {file_name}: download falhou ({exc})", flush=True)
                continue
            if res["format"].upper() != "ZIP":
                continue
            target = layout.get(file_name) or layout.get(None)
            if target is None:
                continue
            dataset, partition_cols = target
            zip_path = RAW / file_name
            meta_path = RAW / f"{zip_path.stem}.meta.json"

            t0 = time.time()
            status = with_retry(lambda: download(res["url"], zip_path, res["size"]))
            print(f"{file_name}: download {status} ({time.time() - t0:.0f}s)", flush=True)
            if status == "skipped" and meta_path.exists():
                continue

            extract_dir = RAW / "extracted" / zip_path.stem
            with zipfile.ZipFile(zip_path) as zf:
                zf.extractall(extract_dir)
            csvs = sorted(extract_dir.glob("*.csv"))
            assert len(csvs) == 1, f"{file_name}: esperava 1 CSV, achei {len(csvs)}"
            for csv_path in csvs:
                encoding, sep = sniff_csv(csv_path)
                out_dir = BRONZE / dataset
                before = {p for p in out_dir.rglob("*.parquet")}
                spark = spark or (
                    SparkSession.builder.master("local[*]")
                    .config("spark.driver.memory", "6g")
                    .config("spark.sql.shuffle.partitions", "16")
                    .getOrCreate()
                )
                t0 = time.time()
                info = csv_to_bronze(spark, csv_path, out_dir, encoding, sep, partition_cols)
                new_files = {p for p in out_dir.rglob("*.parquet")} - before
                print(f"{csv_path.name}: {info['linhas']} linhas ({time.time() - t0:.0f}s)", flush=True)
                meta_path.write_text(json.dumps({
                    "arquivo": csv_path.name,
                    "url": res["url"],
                    "baixado_em": datetime.fromtimestamp(zip_path.stat().st_mtime).isoformat(timespec="seconds"),
                    "data_geracao_fonte": info["data_geracao_fonte"],
                    "linhas": info["linhas"],
                    "colunas": info["colunas"],
                    "hash_colunas": info["hash_colunas"],
                    "bytes_zip": zip_path.stat().st_size,
                    "bytes_csv": csv_path.stat().st_size,
                    "bytes_parquet": sum(p.stat().st_size for p in new_files),
                    "encoding": encoding,
                    "separador": sep,
                    "status": "ok",
                }))

    if "ibge" in selected:
        raw_dir = BRONZE / "ibge" / "raw"
        raw_dir.mkdir(parents=True, exist_ok=True)
        # tabela -> (variável, fonte); censo vem depois e prevalece sobre estimativa no mesmo ano
        tables = {6579: (9324, "estimativa"), 4709: (93, "censo")}
        frames = []
        for table, (var, fonte) in tables.items():
            def fetch_all():
                resp = requests.get(f"{SIDRA}/{table}/periodos", timeout=60)
                resp.raise_for_status()
                years = [y for y in sorted(int(p["id"]) for p in resp.json()) if y in POP_YEARS]
                url = f"{SIDRA}/{table}/periodos/{'|'.join(map(str, years))}/variaveis/{var}?localidades=N6[all]"
                resp = requests.get(url, timeout=300)
                resp.raise_for_status()
                return years, resp.text

            try:
                years, text = with_retry(fetch_all)
                cache = raw_dir / f"{table}_{'-'.join(map(str, years))}.json"
                cache.write_text(text)
            except Exception:
                # sem rede: só serve o cache da mesma tabela (anos desconhecidos aqui, então pega o que existir)
                cached = sorted(raw_dir.glob(f"{table}_*.json"))
                if not cached:
                    raise
                cache = cached[-1]
                print(f"ibge: fetch da tabela {table} falhou, usando {cache.name}", flush=True)
            for item in json.loads(cache.read_text())[0]["resultados"][0]["series"]:
                for year, value in item["serie"].items():
                    if value.isdigit() and int(year) in POP_YEARS:
                        frames.append((item["localidade"]["id"], int(year), int(value), fonte))
        raw = pd.DataFrame(frames, columns=["cod_municipio", "ano", "populacao", "fonte"])
        raw = raw.drop_duplicates(["cod_municipio", "ano"], keep="last")
        # município que só aparece num ano ainda entra na série completa
        pop = fill_population(raw, POP_YEARS)
        pop["cod_municipio"] = pop["cod_municipio"].astype(str).str.zfill(7)
        out_file = BRONZE / "ibge" / "populacao_municipio_ano.parquet"
        pop.to_parquet(out_file, index=False)
        print(f"ibge: {len(pop)} linhas, {pop.groupby('ano').size().to_dict()}", flush=True)
        print(pop.groupby("fonte").size().to_dict(), flush=True)
        for cache in sorted(raw_dir.glob("*.json")):
            table = cache.stem.split("_")[0]
            years = cache.stem.split("_", 1)[1]
            (RAW / f"sidra_{table}.meta.json").write_text(json.dumps({
                "arquivo": f"sidra_{table}.json",
                "url": f"{SIDRA}/{table}/periodos/{years.replace('-', '|')}/variaveis/{tables[int(table)][0]}?localidades=N6[all]",
                "baixado_em": datetime.fromtimestamp(cache.stat().st_mtime).isoformat(timespec="seconds"),
                "data_geracao_fonte": "",
                "linhas": len(pop),
                "colunas": 4,
                "hash_colunas": "",
                "bytes_zip": "",
                "bytes_csv": "",
                "bytes_parquet": out_file.stat().st_size,
                "encoding": "",
                "separador": "",
                "status": "ok",
            }))

    if "geo" in selected:
        geo_dir = BRONZE / "geo"
        geo_dir.mkdir(parents=True, exist_ok=True)
        for name, reader, year in (("uf", geobr.read_state, 2020), ("municipio", geobr.read_municipality, 2022)):
            path = geo_dir / f"{name}.gpkg"
            if path.exists():
                count = len(gpd.read_file(path))
            else:
                gdf = with_retry(lambda: reader(year=year))
                # geobr devolve float; 7 dígitos como texto é a chave do projeto
                key = "code_muni" if name == "municipio" else "code_state"
                gdf[key] = gdf[key].astype("int64").astype(str)
                # grava em temp e renomeia pra não sobrar gpkg pela metade
                tmp = path.with_suffix(".gpkg.part")
                tmp.unlink(missing_ok=True)
                gdf.to_file(tmp, driver="GPKG")
                tmp.replace(path)
                count = len(gdf)
            print(f"geo: {path.name} ok", flush=True)
            (RAW / f"geobr_{name}.meta.json").write_text(json.dumps({
                "arquivo": path.name,
                "url": f"geobr.read_{'state' if name == 'uf' else 'municipality'}(year={year})",
                "baixado_em": datetime.fromtimestamp(path.stat().st_mtime).isoformat(timespec="seconds"),
                "data_geracao_fonte": "",
                "linhas": count,
                "colunas": "",
                "hash_colunas": "",
                "bytes_zip": "",
                "bytes_csv": "",
                "bytes_parquet": "",
                "encoding": "",
                "separador": "",
                "status": "ok",
            }))

    # metadados reconstruídos do disco a cada execução
    rows = [json.loads(p.read_text()) for p in sorted(RAW.glob("*.meta.json"))]
    out = ROOT / "reports" / "metadados_coleta.csv"
    out.parent.mkdir(exist_ok=True)
    with out.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=META_FIELDS)
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
