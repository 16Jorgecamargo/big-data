# ANEEL - Geração Distribuída

Pipeline em PySpark sobre os dados abertos de geração distribuída (MMGD) da ANEEL, cruzados com população e malhas do IBGE. Projeto final da disciplina de Introdução a Big Data e Data Analytics (Parte 1). O fluxo é bronze (CSV da ANEEL em Parquet, tudo texto) → silver (tipado e limpo) → gold (modelo estrela, também carregado no PostgreSQL). O relatório está em `reports/relatorio.md` e `reports/relatorio.docx`.

Fluxos e diagramas: [docs/flows.md](docs/flows.md).

## Pré-requisitos

- Python 3.12
- Java 21 (PySpark roda em modo local)
- Docker e Docker Compose
- Cerca de 25 GB de disco (os CSVs extraídos ocupam 17,6 GB; bronze em Parquet, silver e gold somam mais alguns GB)
- 16 GB de RAM ou mais

## Ambiente

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
cp .env.example .env
docker compose up -d
docker compose ps
```

O compose usa a porta 5433 no host (`PG_PORT` no `.env`) para não colidir com um Postgres já instalado na 5432.

## Ambiente da Parte 2 (cluster Hadoop + Spark)

Tudo em Docker Compose numa máquina só (8 núcleos, 17 GB de RAM). Uma imagem própria (`docker/Dockerfile`) roda todos os papéis do Hadoop e do Spark.

| Papel | Container | Memória / núcleos para tarefas | Versão |
|---|---|---|---|
| HDFS NameNode | `namenode` (UI em `HDFS_UI_PORT`, padrão 9870) | — | Hadoop 3.4.1 |
| HDFS DataNode × 2 | `datanode1`, `datanode2` (replicação 2) | — | Hadoop 3.4.1 |
| YARN ResourceManager | `resourcemanager` (UI em `YARN_UI_PORT`, padrão 8088) | — | Hadoop 3.4.1 |
| YARN NodeManager × 2 | `nodemanager1`, `nodemanager2` | 2.560 MB e 4 vcores cada | Hadoop 3.4.1 |
| Spark History Server | `spark-history` (UI em `SPARK_HISTORY_PORT`, padrão 18080) | — | Spark 4.0.1 |
| Driver Spark | `spark-client` (repo montado em `/app`) | driver 2 GB; executor 1 GB + 384 MB, 1 núcleo | Spark 4.0.1, Java 17, Python 3.12 |
| Substituto do Supabase | `postgres` | — | PostgreSQL 17.6 |
| Substituto do Atlas | `mongo` | — | MongoDB 8.0 |

```bash
./docker/download.sh          # baixa Hadoop e Spark com retomada e confere o sha512
docker compose build namenode # uma imagem para todos os papéis
docker compose up -d
RUN_CLUSTER_TESTS=1 .venv/bin/pytest tests/test_cluster.py   # job no YARN + 2 datanodes vivos
```

Os jobs rodam no `spark-client`: `docker compose exec spark-client spark-submit /app/<script>.py` (o `spark-defaults.conf` já aponta para o YARN).

## Ordem de execução

| Passo | Comando | Tempo aproximado | Saídas |
|---|---|---|---|
| 1. Coleta | `.venv/bin/python src/coleta.py` | ~30 min na primeira vez (download); ~2 s se já baixado | `data/bronze/`, `reports/metadados_coleta.csv` |
| 2. Limpeza | `.venv/bin/python src/tratamento.py` | ~11 min | `data/silver/`, `reports/log_limpeza.csv` |
| 3. Gold + banco | `.venv/bin/python -m src.gold` | ~2 min 20 s (95 s do pipeline + ~40 s de carga) | `data/gold/` (Parquet e `csv/`), schema `dw` no Postgres |
| 4. Notebook | `.venv/bin/jupyter nbconvert --to notebook --execute --inplace notebooks/projeto_final.ipynb` | ~14 min | benchmark, EDA, efeito da limpeza, `reports/figuras/*.png` |

Os scripts podem rodar de novo: a coleta pula o que já foi baixado; silver, gold e logs são sobrescritos. O notebook precisa da bronze (passo 1) e da silver/gold (passos 2 e 3). Use `python -m src.gold` (e não `python src/gold.py`).

### Execução rápida para testar

```bash
.venv/bin/python src/coleta.py --only usinas        # também aceita pedidos, ibge, geo (pode repetir)
.venv/bin/python src/tratamento.py --ufs AC --anos 2022
.venv/bin/python -m src.gold --sem-postgres         # gera Parquet e CSV sem carregar no banco
```

## Saídas por pasta

- `data/bronze/`: CSVs convertidos em Parquet (texto), população do IBGE, malhas `.gpkg` e PDFs de dicionário. Fora do repositório.
- `data/silver/`: pedidos (1 linha por pedido) e usinas, tipados e limpos. Fora do repositório.
- `data/gold/`: modelo estrela em Parquet e em `csv/` (`;`, UTF-8). Fora do repositório.
- `reports/`: ficha da proposta, dicionário de dados, metadados da coleta, log de limpeza, relatório (`.md` e `.docx`) e `figuras/`.
- `notebooks/projeto_final.ipynb`: benchmark CSV × Parquet, EDA, efeito da limpeza e visualizações.
- `src/`: `coleta.py`, `tratamento.py`, `gold.py`. `tests/`: testes.

## Execução de referência

- Bronze: 67.631.019 linhas em 7 arquivos tabulares; ZIP 1,70 GB, CSV 17,6 GB, Parquet 1,06 GB (redução de 94,0%). Pedidos: 58.229.236 linhas.
- Silver: 1.707.601 pedidos (grão: distribuidora + protocolo, foto mais recente) e 4.735.908 usinas.
- Gold: `fato_pedidos_mensal` 228.060 linhas, `fato_usinas_mensal` 991.030, `dim_tempo` 178, `dim_municipio` 5.574, `dim_distribuidora` 134, `populacao_municipio_ano` 27.855.

> Esses números vêm dos snapshots da ANEEL de 28/10/2026 (pedidos) e 10/11/2026 (usinas). A ANEEL só publica a versão atual das bases, então rodar a coleta hoje baixa dados mais novos e os números podem diferir um pouco dos do relatório. Veja `todo.md` para o que revisar.

## Banco (PostgreSQL)

Subir o Postgres e conferir se está saudável (o `.env` precisa existir, copiado do `.env.example`):

```bash
docker compose up -d
docker compose ps
```

Gerar o gold e carregar no schema `dw`:

```bash
.venv/bin/python -m src.gold
```

Para gerar só os arquivos (Parquet e CSV) sem carregar no banco:

```bash
.venv/bin/python -m src.gold --sem-postgres
```

Consultar uma tabela pelo `psql` do próprio container:

```bash
docker compose exec postgres psql -U gd_user -d gd -c 'select count(*) from dw.fato_usinas_mensal'
```

## Testes

```bash
.venv/bin/pytest -q
```
