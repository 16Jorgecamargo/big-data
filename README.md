# Geração distribuída no Brasil (ANEEL + IBGE)

Projeto final da disciplina de Introdução a Big Data e Data Analytics (UTFPR), com duas partes:

- **Parte 1:** coleta, EDA e limpeza dos dados abertos de geração distribuída da ANEEL, cruzados com a população e as malhas do IBGE, em PySpark local.
- **Parte 2:** a mesma base vai para um cluster Hadoop/YARN/Spark em Docker, com camadas Bronze, Silver e Gold no HDFS. A Gold é modelada como constelação e publicada no Supabase (PostgreSQL) e no MongoDB Atlas. Um painel Streamlit consome os dois bancos, e os testes de desempenho vão de E1 a E12.

```
ANEEL / IBGE ─► src/coleta.py ─► HDFS Bronze ─► spark/silver.py ─► HDFS Silver ─► spark/gold.py ─► HDFS Gold (catálogo Hive)
                                                                                                   │
                                                          spark/serving_cut.py (recorte de 10%) ◄──┘
                                                               │                     │
                                                     supabase/load.py        mongodb/load.py
                                                               ▼                     ▼
                                                         Supabase (dw)        MongoDB Atlas  ──►  app/streamlit_app.py
```

- **Relatório:** `reports/relatorio.md` e `reports/relatorio.docx`.
- **Painel:** [link do Streamlit Community Cloud].
- **Fluxos e diagramas:** [docs/flows.md](docs/flows.md).

## O que está no repositório

| Pasta / arquivo | Conteúdo |
|---|---|
| `src/` | Parte 1: `coleta.py` (download da ANEEL, IBGE e geobr), `tratamento.py` (Silver local) e `gold.py` (estrela da Parte 1 no Postgres) |
| `docker/`, `docker-compose.yml` | cluster: Dockerfile único para Hadoop 3.4.1 e Spark 4.0.1, configs (`docker/conf`) e `download.sh` |
| `hdfs/` | `ingest.py` (Bronze no HDFS, com SHA-256) e `fsck.sh` |
| `spark/` | jobs no YARN: `silver.py`, `gold.py` e `serving_cut.py` (recorte para a nuvem) |
| `warehouse/` | `queries.sql` (10 consultas), `queries.py` (roda no Spark), `modelo.dbml`, `dicionario_gold.md`, `validate.py` (compara os 3 motores) e `check_services.py` |
| `supabase/` | `schema.sql`, `views.sql`, `roles.sql`, `consultas.sql` e `load.py` |
| `mongodb/` | `pipelines.py` (as 10 consultas como pipelines de agregação) e `load.py` |
| `app/` | painel Streamlit (`streamlit_app.py`), `requirements.txt` próprio e `uf.geojson` |
| `benchmarks/` | `plano.md`, `jobs.py`, `run.py`, `resultados.csv` (uma linha por execução), `resumo.csv` e `hardware.json` |
| `notebooks/` | `projeto_final.ipynb` (Parte 1) e `01_ingestao` … `06_visualizacoes` (Parte 2) |
| `reports/` | relatório, logs de limpeza, validações, tamanhos, cargas, planos de execução e `figuras/` |
| `tests/` | testes com pytest |
| `.env.example`, `.streamlit/secrets.toml.example` | modelos de configuração, sem credenciais |

Ficam **fora** do git (veja o `.gitignore`):

- `data/`: ~40 GB, regenerada pelos scripts;
- `docker/dist/`: os tarballs, baixados pelo `download.sh`;
- `.env` e `.streamlit/secrets.toml`: as credenciais;
- `.venv/` e os caches.

## Pré-requisitos

- Linux ou WSL2, com Docker e Docker Compose.
- Python 3.12 e Java 17 ou 21. O Java só é preciso para rodar o PySpark fora do cluster, na Parte 1 e nos benchmarks de `local[4]`.
- **Memória e disco:** 16 GB de RAM; o cluster usa ~9 GB. São ~60 GB livres em disco: a Bronze local tem 17,6 GB em CSV, o HDFS guarda tudo com replicação 2, e os benchmarks criam cópias.
- **Contas gratuitas:** Supabase, MongoDB Atlas, GitHub e Streamlit Community Cloud.

## 1. Ambiente local

```bash
git clone <url-do-repo> && cd <repo>
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
cp .env.example .env              # funciona como está para rodar tudo localmente
.venv/bin/pytest -q               # testes rápidos, sem rede e sem cluster
```

## 2. Cluster Hadoop + Spark (Docker)

```bash
./docker/download.sh                    # baixa Hadoop e Spark (com retomada) e confere o sha512
docker compose build namenode           # uma imagem para todos os papéis
docker compose up -d
docker compose ps                       # todos "running"/"healthy"
RUN_CLUSTER_TESTS=1 .venv/bin/pytest tests/test_cluster.py   # job no YARN + 2 DataNodes vivos
```

| Papel | Container | Recursos | Interface web |
|---|---|---|---|
| HDFS NameNode | `namenode` | — | http://localhost:9870 |
| HDFS DataNode × 2 | `datanode1`, `datanode2` | replicação 2 | — |
| YARN ResourceManager | `resourcemanager` | — | http://localhost:8088 |
| YARN NodeManager × 2 | `nodemanager1`, `nodemanager2` | 2.560 MB e 4 vcores cada | — |
| Spark History Server | `spark-history` | event log no HDFS | http://localhost:18080 |
| Cliente Spark | `spark-client` | repositório montado em `/app`; driver de 2 GB | Spark UI em http://localhost:4040 |
| Postgres e Mongo locais | `postgres` (5433), `mongo` (27018) | ensaio do Supabase e do Atlas | — |

As portas mudam pelo `.env`. Os jobs rodam dentro do `spark-client`: `docker compose exec spark-client spark-submit /app/<script>.py`. O `spark-defaults.conf` já aponta para o YARN.

## 3. Pipeline completo

Rode os passos em ordem. Todos podem ser repetidos: a coleta e a ingestão pulam o que já foi feito, e as camadas são sobrescritas.

| # | Passo | Comando | Tempo aprox. |
|---|---|---|---|
| 1 | Coleta (ANEEL, IBGE, geobr) | `.venv/bin/python src/coleta.py` | ~30 min na 1ª vez |
| 2 | Bronze no HDFS | `docker compose exec spark-client python3 /app/hdfs/ingest.py` | ~10 min |
| 3 | Silver no YARN | `docker compose exec spark-client spark-submit /app/spark/silver.py` | ~45 min |
| 4 | Gold e catálogo Hive | `docker compose exec spark-client spark-submit /app/spark/gold.py` | ~5 min |
| 5 | As 10 consultas na Gold | `docker compose exec spark-client spark-submit /app/warehouse/queries.py --run` | ~1 min |
| 6 | Recorte para a nuvem | `docker compose exec spark-client spark-submit /app/spark/serving_cut.py --fracao 0.10` | ~3 min |
| 7 | Carga no Supabase | `.venv/bin/python -m supabase.load` | ~1,5 min |
| 8 | Carga no MongoDB | `.venv/bin/python -m mongodb.load` | ~8 min no Atlas M0 |
| 9 | Spark sobre o recorte e validação | `docker compose exec spark-client spark-submit /app/warehouse/queries.py --run --serving --out spark_recorte` e depois `.venv/bin/python -m warehouse.validate` | ~2 min |
| 10 | Conferir serviços e usuários | `.venv/bin/python -m warehouse.check_services` | segundos |
| 11 | Benchmarks | `docker compose exec spark-client spark-submit /app/benchmarks/jobs.py prepare` (uma vez) e depois `.venv/bin/python benchmarks/run.py E1 E2 E3 E4 E5 E6 E7 E8 E9 E10 E11 E12 --summary` | ~6 h |
| 12 | Notebooks | `.venv/bin/jupyter nbconvert --to notebook --execute --inplace notebooks/0*.ipynb` | ~3 min |

**Como os notebooks rodam.**

- Por padrão (`RODAR = False`), cada notebook lê os registros que o seu passo gravou em `reports/`, `data/` e `benchmarks/`. Assim eles rodam do início ao fim em minutos.
- Com `RODAR = True` na primeira célula, o notebook refaz o passo.

**Atalhos para testar rápido:**

- `src/coleta.py --only usinas`;
- `src/tratamento.py --ufs AC --anos 2022`;
- `benchmarks/run.py E7 --reps 0`.

Os passos 7 a 10 usam as URLs do `.env`. Com os valores do `.env.example`, eles carregam no Postgres e no Mongo dos containers, o que serve de ensaio antes da nuvem.

## 4. Configuração da nuvem

### 4.1 Supabase (PostgreSQL)

1. Em https://supabase.com, crie um projeto no plano Free.
   - Anote a **senha do banco**.
   - A região fica fixa depois de criada. Prefira `sa-east-1` (São Paulo): este projeto usou `us-east-2`, e isso soma ~150 ms em cada consulta.
2. Em **Connect → Session pooler**, copie a URI, que tem o formato `postgresql://postgres.<id>:<senha>@aws-0-<regiao>.pooler.supabase.com:5432/postgres`. No `.env`:
   ```
   SUPABASE_DB_URL=postgresql://postgres.<id>:<senha>@aws-0-<regiao>.pooler.supabase.com:5432/postgres
   SUPABASE_DB_URL_RO=postgresql://dashboard.<id>:<outra-senha>@aws-0-<regiao>.pooler.supabase.com:5432/postgres
   SUPABASE_REGION=<regiao>
   ```
   - Use o **session pooler**, na porta 5432. A conexão direta é só IPv6, e o transaction pooler não aceita `COPY`.
   - A senha do `dashboard` é você quem escolhe. O `supabase/load.py` cria o usuário com ela (`supabase/roles.sql`) e dá só `USAGE` e `SELECT` no schema `dw`.
3. Rode `.venv/bin/python -m supabase.load`. Ele cria o schema `dw`, carrega com `COPY`, cria índices e materialized views e grava os tempos e tamanhos em `reports/`.
4. O plano Free pausa após 7 dias sem uso. Abra o painel na véspera da apresentação.

### 4.2 MongoDB Atlas

1. Em https://cloud.mongodb.com, crie um cluster **M0** (grátis), de preferência em `sa-east-1`.
2. Em **Database Access**, crie dois usuários:
   - `loader`: role `readWrite` no banco `dw_geracao_distribuida`, usado na carga;
   - `dashboard`: role `read` no mesmo banco, usado no painel e nos benchmarks.
3. Em **Network Access**, libere o seu IP. Para o Streamlit Community Cloud, que não tem IP fixo, é preciso liberar `0.0.0.0/0`. Isso é aceitável aqui, porque o painel só usa o usuário `dashboard`, que é somente leitura.
4. Em **Connect → Drivers**, copie a URI `mongodb+srv://...`. No `.env`:
   ```
   MONGODB_URI=mongodb+srv://loader:<senha>@<cluster>.mongodb.net/?retryWrites=true&w=majority
   MONGODB_URI_RO=mongodb+srv://dashboard:<senha>@<cluster>.mongodb.net/?retryWrites=true&w=majority
   MONGODB_DB=dw_geracao_distribuida
   MONGODB_REGION=sa-east-1
   ```
   O `MONGO_ROOT_PASSWORD` é só do Mongo local e não é usado com o Atlas.
5. Rode `.venv/bin/python -m mongodb.load`. Ele carrega as coleções `usinas`, `pedidos`, `populacao` e `agg_*` em lotes, cria os índices compostos e grava o `explain` em `reports/mongodb_explain.txt`.

**Recorte.** Os planos gratuitos têm ~500 MB, então as duas fatos vão numa amostra estratificada de 10%. Dimensões e agregados vão completos. A justificativa está em `reports/comparacao_modelos.md` e no relatório (seção 6). Com o recorte, o Supabase ocupa 135 MB e o Atlas 346 MB.

### 4.3 Conferir

```bash
.venv/bin/python -m warehouse.check_services   # conexão, latência, tamanho e escrita bloqueada para os usuários dashboard
.venv/bin/python -m warehouse.validate         # as 10 consultas iguais em Spark, Supabase e Atlas
```

## 5. Painel Streamlit

**Local:**

```bash
.venv/bin/streamlit run app/streamlit_app.py
```

O painel lê as credenciais de `.streamlit/secrets.toml`. Se o arquivo não existir, ele usa o `.env`.

**Publicar no Streamlit Community Cloud:**

1. Envie o repositório para o GitHub.
2. Em https://share.streamlit.io, clique em **Create app**. Escolha o repositório, o branch `main` e o arquivo `app/streamlit_app.py`. Em *Advanced settings*, escolha Python 3.12.
   - As dependências vêm de `app/requirements.txt`, que é leve e não inclui pyspark.
3. Em **Advanced settings → Secrets**, cole o conteúdo de `.streamlit/secrets.toml.example` preenchido. Use só as URIs dos usuários `dashboard`:
   ```toml
   SUPABASE_DB_URL_RO = "postgresql://dashboard.<id>:<senha>@aws-0-<regiao>.pooler.supabase.com:5432/postgres"
   MONGODB_URI_RO = "mongodb+srv://dashboard:<senha>@<cluster>.mongodb.net/?retryWrites=true&w=majority"
   MONGODB_DB = "dw_geracao_distribuida"
   ```
4. Confira se o Atlas libera `0.0.0.0/0` (passo 4.2.3).

**O que o painel tem:**

- **Barra lateral:**
  - a fonte (Supabase ou Atlas), com números iguais nas duas;
  - os filtros de período, região/UF e classe GD, aplicados no `WHERE` e no `$match`.
- **Páginas:**
  - Visão geral, com indicadores;
  - Análises, com 2 mapas coropléticos;
  - Desempenho, com gráficos lidos do `benchmarks/resultados.csv`.
- **Tempo e cache:** cada página mostra o tempo de cada consulta. Há cache com `st.cache_data` (ttl de 1 h) e conexões em `st.cache_resource`.

## Números de referência

Snapshots da ANEEL: pedidos de 28/10/2026 e usinas de 27/11/2026.

| Camada | Volume |
|---|---|
| Bronze | 7 CSVs, 67.727.046 linhas, 17,6 GB |
| Silver | 1.707.601 pedidos e 4.749.357 usinas |
| Gold | `fato_usina` 4.749.357, `fato_pedido` 1.696.613, 7 dimensões, `populacao_municipio_ano` 27.855 |
| Recorte na nuvem | 475.252 usinas e 169.805 pedidos |

A ANEEL publica só a versão atual das bases. Rodar a coleta hoje baixa dados mais novos, e os números podem mudar um pouco.

## Testes

```bash
.venv/bin/pytest -q                                          # unidade e integração local
RUN_CLUSTER_TESTS=1 .venv/bin/pytest tests/test_cluster.py   # exige o cluster no ar
```

## Parte 1 (modo local, sem cluster)

O pipeline original continua funcionando sem o Hadoop:

```bash
docker compose up -d postgres
.venv/bin/python src/coleta.py
.venv/bin/python src/tratamento.py          # ~11 min: data/silver + reports/log_limpeza.csv
.venv/bin/python -m src.gold                # ~2 min: data/gold + schema dw no Postgres local (--sem-postgres para pular)
.venv/bin/jupyter nbconvert --to notebook --execute --inplace notebooks/projeto_final.ipynb   # ~14 min
```
