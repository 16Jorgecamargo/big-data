# ANEEL - Geração Distribuída

Pipeline em PySpark sobre os dados abertos de geração distribuída (MMGD) da ANEEL, cruzados com dados do IBGE. Projeto final da disciplina de Introdução a Big Data e Data Analytics.

## Pré-requisitos

- Python 3.12
- Java 21 (PySpark roda em modo local)
- Docker e Docker Compose
- Cerca de 8 GB de RAM livres

## Ambiente

Subir o Postgres (o compose usa a porta 5433 no host, `PG_PORT` no `.env`, para não colidir com um Postgres já instalado na 5432):

```bash
cp .env.example .env
docker compose up -d
docker compose ps
```

Criar o venv e instalar as dependências:

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

Rodar os testes:

```bash
.venv/bin/pytest -q
```

## Banco (PostgreSQL)

Subir o Postgres e conferir se está saudável:

```bash
docker compose up -d
```

O `.env` precisa existir (copie do `.env.example`) e a porta é a 5433 (`PG_PORT`).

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
