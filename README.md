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
