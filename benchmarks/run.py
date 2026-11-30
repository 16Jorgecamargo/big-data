import argparse
import csv
import json
import os
import platform
import re
import statistics
import subprocess
import sys
import threading
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

import psutil

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
RESULTS = ROOT / "benchmarks" / "resultados.csv"
COLUMNS = ["experimento", "tecnologia", "formato", "fracao_dados", "executores", "repeticao", "tempo_s", "consulta", "memoria_mb", "cpu_pct",
           "shuffle_mb", "tarefas", "disco_mb", "linhas_resultado", "latencia_rede_ms", "tempo_servidor_ms", "regiao", "periodo_dia", "observacao"]
KEY = ["experimento", "tecnologia", "formato", "fracao_dados", "executores", "consulta", "repeticao"]
TIMEOUT_S = 1800
MEMORY_ERRORS = ("OutOfMemoryError", "MemoryError", "Container killed by YARN for exceeding", "Cannot allocate memory", "Killed")
FRACTIONS = ["0.1", "0.25", "0.5", "1.0"]
# executor pequeno para caber 4 por cluster (2 NodeManagers de 2560 MB): 512m + 384m de overhead
SPARK_CONF = ["--executor-memory", "512m", "--conf", "spark.yarn.am.memory=256m", "--conf", "spark.dynamicAllocation.enabled=false"]


def periodo_dia(now=None):
    h = (now or datetime.now()).hour
    return "manha" if 6 <= h < 12 else "tarde" if 12 <= h < 18 else "noite"


def observacao_for(url):
    return "local_stand_in" if urlsplit(url).hostname in ("localhost", "127.0.0.1", "postgres", "mongo") else ""


def run_with_timeout(cmd, timeout_s=TIMEOUT_S):
    t0 = time.perf_counter()
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, cwd=ROOT)
    ps = psutil.Process(proc.pid)
    peak, cpu = 0.0, 0.0
    lines = []
    reader = threading.Thread(target=lambda: lines.extend(proc.stdout), daemon=True)
    reader.start()
    timed_out = False
    while proc.poll() is None:
        try:
            tree = [ps, *ps.children(recursive=True)]
            peak = max(peak, sum(p.memory_info().rss for p in tree) / 2**20)
            cpu = sum(sum(p.cpu_times()[:2]) for p in tree)
        except psutil.Error:
            pass
        if time.perf_counter() - t0 > timeout_s:
            timed_out = True
            for p in [ps, *ps.children(recursive=True)]:
                try:
                    p.kill()
                except psutil.Error:
                    pass
            break
        time.sleep(0.2)
    proc.wait()
    reader.join(timeout=5)
    wall = time.perf_counter() - t0
    out = "".join(lines)
    results = [json.loads(line[len("RESULT "):]) for line in out.splitlines() if line.startswith("RESULT ")]
    if timed_out:
        tempo = "falha_timeout"
    elif proc.returncode != 0:
        tempo = "falha_memoria" if proc.returncode == 137 or any(m in out for m in MEMORY_ERRORS) else "falha_erro"
    else:
        tempo = round(wall, 3)
    return {"tempo_s": tempo, "memoria_mb": round(peak, 1), "cpu_pct": round(cpu / wall * 100, 1) if wall else None, "stdout": out, "results": results}


def read_rows(path=RESULTS):
    if not Path(path).exists():
        return []
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def append_rows(path, rows):
    path = Path(path)
    new = not path.exists()
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS, extrasaction="ignore")
        if new:
            w.writeheader()
        w.writerows([{c: ("" if r.get(c) is None else r.get(c)) for c in COLUMNS} for r in rows])


def done_keys(path=RESULTS):
    return {tuple(r[k] for k in KEY) for r in read_rows(path)}


def run_key(row):
    return tuple(str(row.get(k, "") if row.get(k) is not None else "") for k in KEY if k != "consulta")


def spark_cmd(job_args, executors):
    master = ["--master", "local[4]"] if executors == "local" else ["--num-executors", str(executors)]
    # timeout dentro do container: matar só o docker exec deixaria o driver vivo
    return ["docker", "compose", "exec", "-T", "spark-client", "timeout", "-s", "TERM", "-k", "15", str(TIMEOUT_S),
            "spark-submit", *master, *SPARK_CONF, "/app/benchmarks/jobs.py", *job_args]


def subprocess_rows(base, cmd):
    r = run_with_timeout(cmd)
    if isinstance(r["tempo_s"], str) or not r["results"]:
        tail = " | ".join(r["stdout"].strip().splitlines()[-3:])[-300:]
        return [{**base, "tempo_s": r["tempo_s"] if isinstance(r["tempo_s"], str) else "falha_erro", "memoria_mb": r["memoria_mb"], "observacao": tail}]
    # tempo medido dentro do job (sem a subida da JVM e do YARN); memória e CPU do job quando ele informa
    return [{**base, "memoria_mb": r["memoria_mb"], "cpu_pct": r["cpu_pct"], **res} for res in r["results"]]


def e1(args):
    for frac in FRACTIONS:
        pandas = [sys.executable, str(ROOT / "benchmarks" / "jobs.py"), "agg", "--engine", "pandas", "--fracao", frac]
        yield {"tecnologia": "pandas", "formato": "csv", "fracao_dados": frac, "executores": 1}, pandas
        yield {"tecnologia": "pyspark_local", "formato": "csv", "fracao_dados": frac, "executores": "local[4]"}, spark_cmd(["agg", "--fracao", frac], "local")
        yield {"tecnologia": "pyspark_cluster", "formato": "csv", "fracao_dados": frac, "executores": 4}, spark_cmd(["agg", "--fracao", frac], 4)


def e2(args):
    for fmt in ("csv", "csv_gzip", "parquet_snappy", "parquet_zstd"):
        yield {"tecnologia": "pyspark_cluster", "formato": fmt, "fracao_dados": "1.0", "executores": 4}, spark_cmd(["agg", "--formato", fmt, "--fracao", "1.0"], 4)


def e3(args):
    for mode in ("schema_explicito", "schema_inferido"):
        extra = ["--infer"] if mode == "schema_inferido" else []
        yield {"tecnologia": "pyspark_cluster", "formato": f"csv_{mode}", "fracao_dados": "0.25", "executores": 4}, spark_cmd(["agg", "--fracao", "0.25", *extra], 4)


def e4(args):
    for n in (1, 2, 4):
        yield {"tecnologia": "pyspark_cluster", "formato": "csv", "fracao_dados": "1.0", "executores": n}, spark_cmd(["agg", "--fracao", "1.0"], n)


def e5(args):
    for mode in ("broadcast", "sortmerge"):
        yield {"tecnologia": "pyspark_cluster", "formato": f"join_{mode}", "fracao_dados": "silver", "executores": 4}, spark_cmd(["join", "--mode", mode], 4)


def e6(args):
    for layout in ("particionado", "plano"):
        yield {"tecnologia": "pyspark_cluster", "formato": f"parquet_{layout}", "fracao_dados": "silver", "executores": 4}, spark_cmd(["filter", "--layout", layout], 4)


def e8(args):
    for camada in ("silver", "gold"):
        yield {"tecnologia": "pyspark_cluster", "formato": f"parquet_{camada}", "fracao_dados": camada, "executores": 4}, spark_cmd(["queries", "--camada", camada], 4)


def e12(args):
    yield {"tecnologia": "spark_sql", "formato": "parquet", "fracao_dados": "recorte", "executores": 4}, spark_cmd(["queries", "--camada", "recorte"], 4)


def e7_rows(args):
    rows = []
    preparo = json.loads((ROOT / "benchmarks" / "preparo.json").read_text()) if (ROOT / "benchmarks" / "preparo.json").exists() else {}
    paths = {"csv_original_bronze": "/datalake/bronze/pedidos", **{f: f"/datalake/bench/pedidos/{f}/fracao=1.0" for f in ("csv", "csv_gzip", "parquet_snappy", "parquet_zstd")}}
    for fmt, path in paths.items():
        out = subprocess.run(["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfs", "-du", "-s", path], capture_output=True, text=True, cwd=ROOT).stdout.split()
        write_s = preparo.get("csv_1.0" if fmt == "csv" else fmt)
        rows.append({"experimento": "E7", "tecnologia": "hdfs", "formato": fmt, "fracao_dados": "1.0", "executores": "-", "repeticao": 1,
                     "tempo_s": write_s if write_s is not None else "", "disco_mb": round(int(out[0]) / 2**20, 1) if out else "",
                     "observacao": "medida única; tempo_s = escrita no preparo; disco_mb sem contar réplicas" + ("; bronze sem reescrita (tem CPF/CNPJ)" if fmt == "csv_original_bronze" else "")})
    return rows


def e9_rows(args, rep):
    import psycopg
    from supabase.load import HERE, env
    from warehouse.queries import load_queries
    from mongodb.pipelines import DEFAULTS

    url = env("SUPABASE_DB_URL_RO")
    base = {"experimento": "E9", "tecnologia": "supabase", "formato": "postgres", "fracao_dados": "recorte", "executores": "-",
            "regiao": "local" if observacao_for(url) else os.environ.get("SUPABASE_REGION", ""), "observacao": observacao_for(url) or "cache do servidor não é limpo entre repetições"}
    rows = []
    with psycopg.connect(url, connect_timeout=30) as conn:
        conn.execute("SET statement_timeout = '30min'")
        for name, sql in load_queries(HERE / "consultas.sql").items():
            t = time.perf_counter()
            conn.execute("SELECT 1").fetchone()
            lat = (time.perf_counter() - t) * 1000
            t = time.perf_counter()
            res = conn.execute(sql, DEFAULTS).fetchall()
            wall = time.perf_counter() - t
            plan = conn.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + sql, DEFAULTS).fetchone()[0][0]
            rows.append({**base, "consulta": name, "repeticao": rep, "tempo_s": round(wall, 4), "linhas_resultado": len(res),
                         "latencia_rede_ms": round(lat, 2), "tempo_servidor_ms": round(plan["Execution Time"], 2)})
    return rows


def max_exec_ms(node):
    # o explain de pipeline aninha o tempo em estágios diferentes conforme a versão; pega o maior
    found = []
    if isinstance(node, dict):
        for k, v in node.items():
            if k in ("executionTimeMillis", "executionTimeMillisEstimate") and isinstance(v, (int, float)):
                found.append(v)
            else:
                found.append(max_exec_ms(v))
    elif isinstance(node, list):
        found = [max_exec_ms(v) for v in node]
    found = [f for f in found if f is not None]
    return max(found) if found else None


def e10_rows(args, rep):
    from mongodb.load import connect, env
    from mongodb.pipelines import DEFAULTS, PIPELINES

    url = env("MONGODB_URI_RO")
    db = connect("MONGODB_URI_RO")
    base = {"experimento": "E10", "tecnologia": "mongodb_atlas", "formato": "documento", "fracao_dados": "recorte", "executores": "-",
            "regiao": "local" if observacao_for(url) else os.environ.get("MONGODB_REGION", ""), "observacao": observacao_for(url) or "cache do servidor não é limpo entre repetições"}
    rows = []
    for name, (coll, fn) in PIPELINES.items():
        t = time.perf_counter()
        db.command("ping")
        lat = (time.perf_counter() - t) * 1000
        t = time.perf_counter()
        res = list(db[coll].aggregate(fn(DEFAULTS), allowDiskUse=True, maxTimeMS=TIMEOUT_S * 1000))
        wall = time.perf_counter() - t
        plan = db.command({"explain": {"aggregate": coll, "pipeline": fn(DEFAULTS), "cursor": {}}, "verbosity": "executionStats"})
        rows.append({**base, "consulta": name, "repeticao": rep, "tempo_s": round(wall, 4), "linhas_resultado": len(res),
                     "latencia_rede_ms": round(lat, 2), "tempo_servidor_ms": max_exec_ms(plan)})
    db.client.close()
    return rows


def e11_rows(args, rep):
    import psycopg
    from mongodb.load import connect
    from supabase.load import env

    rows = []
    pg_url, mg_url = env("SUPABASE_DB_URL_RO"), env("MONGODB_URI_RO")
    with psycopg.connect(pg_url, connect_timeout=30) as conn:
        db = connect("MONGODB_URI_RO")
        for tech, fn, url, region in (("supabase", lambda: conn.execute("SELECT 1").fetchone(), pg_url, "SUPABASE_REGION"),
                                      ("mongodb_atlas", lambda: db.command("ping"), mg_url, "MONGODB_REGION")):
            for i in range(20):
                t = time.perf_counter()
                fn()
                ms = (time.perf_counter() - t) * 1000
                rows.append({"experimento": "E11", "tecnologia": tech, "formato": "select_1" if tech == "supabase" else "ping", "fracao_dados": "-",
                             "executores": "-", "repeticao": rep, "consulta": f"amostra_{i + 1:02d}", "tempo_s": round(ms / 1000, 5), "latencia_rede_ms": round(ms, 2),
                             "regiao": "local" if observacao_for(url) else os.environ.get(region, ""), "observacao": observacao_for(url)})
        db.client.close()
    return rows


SUBPROCESS_EXPERIMENTS = {"E1": e1, "E2": e2, "E3": e3, "E4": e4, "E5": e5, "E6": e6, "E8": e8, "E12": e12}
INPROCESS_EXPERIMENTS = {"E9": e9_rows, "E10": e10_rows, "E11": e11_rows}
EXPERIMENTS = {**SUBPROCESS_EXPERIMENTS, **INPROCESS_EXPERIMENTS, "E7": e7_rows}


def write_hardware():
    path = ROOT / "benchmarks" / "hardware.json"
    if path.exists():
        return
    cpu = next((l.split(":", 1)[1].strip() for l in Path("/proc/cpuinfo").read_text().splitlines() if l.startswith("model name")), platform.processor())
    info = {"cpu": cpu, "nucleos_logicos": psutil.cpu_count(), "nucleos_fisicos": psutil.cpu_count(logical=False),
            "ram_gb": round(psutil.virtual_memory().total / 2**30, 1), "so": platform.platform(), "python": platform.python_version(),
            "disco_livre_gb": round(psutil.disk_usage(str(ROOT)).free / 2**30, 1),
            "cluster": "2 datanodes, 2 NodeManagers de 2560 MB / 4 vcores, Hadoop 3.4.1, Spark 4.0.1, Java 17",
            "executor_benchmark": "512m + 384m overhead, 1 core; AM 256m; pyspark_local = local[4] com driver 2g",
            "pandas_teto_memoria_gb": int(os.environ.get("BENCH_PANDAS_MEM_GB", "6")),
            "cache_so": "não limpo (drop_caches pede root no host); cada repetição abre sessão Spark nova",
            "registrado_em": datetime.now().isoformat(timespec="seconds")}
    path.write_text(json.dumps(info, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def summary(path=RESULTS, out=ROOT / "benchmarks" / "resumo.csv"):
    groups = {}
    for r in read_rows(path):
        k = (r["experimento"], r["tecnologia"], r["formato"], r["fracao_dados"], r["executores"], r["consulta"] if r["experimento"] != "E11" else "")
        groups.setdefault(k, []).append(r)
    rows = []
    for k, rs in sorted(groups.items()):
        ok = [float(r["tempo_s"]) for r in rs if r["repeticao"] != "0" and re.fullmatch(r"[0-9.]+", r["tempo_s"] or "")]
        cold = [r["tempo_s"] for r in rs if r["repeticao"] == "0"]
        fails = sorted({r["tempo_s"] for r in rs if (r["tempo_s"] or "").startswith("falha")})
        srv = [float(r["tempo_servidor_ms"]) for r in rs if r["repeticao"] != "0" and r["tempo_servidor_ms"]]
        lat = [float(r["latencia_rede_ms"]) for r in rs if r["repeticao"] != "0" and r["latencia_rede_ms"]]
        rows.append({"experimento": k[0], "tecnologia": k[1], "formato": k[2], "fracao_dados": k[3], "executores": k[4], "consulta": k[5],
                     "n": len(ok), "mediana_s": round(statistics.median(ok), 4) if ok else "", "desvio_s": round(statistics.stdev(ok), 4) if len(ok) > 1 else "",
                     "fria_s": cold[0] if cold else "", "mediana_servidor_ms": round(statistics.median(srv), 2) if srv else "",
                     "mediana_latencia_ms": round(statistics.median(lat), 2) if lat else "", "falhas": ";".join(fails)})
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    return rows


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("experiments", nargs="*")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--force", action="store_true", help="apaga as linhas já gravadas destes experimentos e roda de novo")
    ap.add_argument("--summary", action="store_true")
    ap.add_argument("--out", default=str(RESULTS))
    args = ap.parse_args(argv)
    from dotenv import load_dotenv

    load_dotenv(ROOT / ".env")
    out = Path(args.out)
    if args.force and out.exists():
        keep = [r for r in read_rows(out) if r["experimento"] not in args.experiments]
        out.unlink()
        if keep:
            append_rows(out, keep)
    write_hardware()
    for exp in args.experiments:
        done = {tuple(r[k] for k in KEY if k != "consulta") for r in read_rows(out)}
        if exp == "E7":
            if not any(k[0] == "E7" for k in done):
                append_rows(out, e7_rows(args))
            continue
        for rep in range(args.reps + 1):  # repetição 0 = execução fria, fora da mediana
            if exp in INPROCESS_EXPERIMENTS:
                if any(k[0] == exp and k[-1] == str(rep) for k in done):
                    continue
                try:
                    rows = INPROCESS_EXPERIMENTS[exp](args, rep)
                except Exception as e:  # cota, rede, timeout do servidor: vira resultado, não derruba o runner
                    rows = [{"experimento": exp, "repeticao": rep, "tempo_s": "falha_erro", "observacao": f"{type(e).__name__}: {str(e)[:200]}"}]
                for r in rows:
                    r.setdefault("periodo_dia", periodo_dia())
                append_rows(out, rows)
                print(exp, rep, len(rows), "linhas", flush=True)
                continue
            for base, cmd in SUBPROCESS_EXPERIMENTS[exp](args):
                base = {"experimento": exp, **base, "repeticao": rep}
                if run_key(base) in done:
                    continue
                rows = subprocess_rows(base, cmd)
                for r in rows:
                    r["periodo_dia"] = periodo_dia()
                    r.setdefault("regiao", "local")
                append_rows(out, rows)
                print(exp, rep, base["tecnologia"], base["formato"], base["fracao_dados"], base["executores"], [r["tempo_s"] for r in rows][:3], flush=True)
    if args.summary:
        summary(out)


if __name__ == "__main__":
    main()
