# Fluxos do projeto

Visão dos fluxos de dados e de execução do pipeline de geração distribuída (ANEEL + IBGE).

## 1. Fluxo de dados (camadas)

```mermaid
flowchart LR
    subgraph Fontes
        A1[ANEEL CKAN<br/>pedidos de conexão<br/>5 ZIPs por região]
        A2[ANEEL CKAN<br/>empreendimentos GD<br/>+ técnicas FV]
        A3[ANEEL CKAN<br/>dicionários PDF]
        I1[IBGE SIDRA<br/>população 6579 + 4709]
        I2[geobr<br/>malhas UF e município]
    end

    subgraph Bronze["data/bronze (tudo texto)"]
        B1[pedidos<br/>ano= / uf=]
        B2[usinas<br/>uf=]
        B3[usinas_tecnicas_fv]
        B4[ibge/populacao_municipio_ano]
        B5[geo/*.gpkg]
        B6[raw/docs/*.pdf]
    end

    subgraph Silver["data/silver (tipado e limpo)"]
        S1[pedidos<br/>1 linha por pedido]
        S2[usinas<br/>com data de conexão]
    end

    subgraph Gold["data/gold (modelo estrela)"]
        G1[fato_pedidos_mensal]
        G2[fato_usinas_mensal]
        G3[dim_tempo / dim_municipio / dim_distribuidora]
        G4[populacao_municipio_ano]
    end

    PG[(PostgreSQL<br/>schema dw)]

    A1 --> B1
    A2 --> B2
    A2 --> B3
    A3 --> B6
    I1 --> B4
    I2 --> B5

    B1 --> S1
    B2 --> S2
    B3 --> S2
    B4 --> S1
    B4 --> S2

    S1 --> G1
    S2 --> G2
    B5 --> G3
    B4 --> G4
    G1 & G2 & G3 & G4 --> PG
```

## 2. Ordem de execução

```mermaid
flowchart TD
    D[docker compose up -d] --> C
    C[src/coleta.py<br/>download + CSV para Parquet + metadados] --> N1
    N1[notebook seções 1-2<br/>benchmark + EDA] --> T
    T[src/tratamento.py<br/>bronze para silver + log_limpeza.csv] --> N2
    N2[notebook seção 3<br/>efeito da limpeza] --> G
    G[src/gold.py<br/>silver para gold + carga no Postgres] --> N3
    N3[notebook seção 4<br/>visualizações] --> R[reports/relatorio.md e .docx]
```

| Passo | Comando | Saídas |
|---|---|---|
| Banco | `docker compose up -d` | Postgres na porta 5433 |
| Coleta | `.venv/bin/python src/coleta.py` | `data/bronze/`, `reports/metadados_coleta.csv` |
| Limpeza | `.venv/bin/python src/tratamento.py` | `data/silver/`, `reports/log_limpeza.csv` |
| Gold | `.venv/bin/python -m src.gold` (ou `--sem-postgres`) | `data/gold/` (Parquet e CSV), schema `dw` |
| Notebook | `.venv/bin/jupyter nbconvert --to notebook --execute --inplace notebooks/projeto_final.ipynb` | gráficos e tabelas |

Todos os scripts podem rodar de novo: a coleta pula o que já foi baixado, e silver, gold e logs são sobrescritos.

## 3. Coleta (`coleta.py`)

```mermaid
flowchart TD
    A[CKAN package_show] --> B{recurso}
    B -->|ZIP| C[download com retry<br/>arquivo .part]
    B -->|PDF| P[download em raw/docs<br/>falha só avisa]
    C --> D{ZIP completo e<br/>sidecar existe?}
    D -->|sim| E[pula]
    D -->|não| F[extrai CSV]
    F --> G[detecta encoding e separador]
    G --> H[Spark lê tudo como texto]
    H --> I[grava Parquet particionado]
    I --> J[sidecar .meta.json]
    J --> K[metadados_coleta.csv<br/>reconstruído dos sidecars]
```

## 4. Grão dos pedidos (silver)

Os 58,2 milhões de linhas da bronze são fotos mensais do estoque de pedidos (uma por `DatPrzEnvio`).

```mermaid
flowchart LR
    A[58.229.236 linhas<br/>49 fotos mensais] --> B[chave:<br/>distribuidora + protocolo]
    B --> C[vale a foto<br/>mais recente]
    C --> D[1.707.601 pedidos]
    D --> E{protocolo em<br/>notação científica?}
    E -->|sim| F[protocolo_ambiguo = true<br/>fora das contagens]
    E -->|não| G[pedido válido]
    G --> H{solicitação entre<br/>07/01/2022 e 07/01/2023?}
    H -->|sim| I[dentro_da_janela = true]
    H -->|não| J[dentro_da_janela = false]
```

## 5. Qual base responde cada pergunta

```mermaid
flowchart LR
    U[usinas<br/>conexões desde 2012] --> Q1[Q1 série mensal 2021-2025<br/>antes e depois da Lei 14.300]
    U --> Q2[Q2 potência por 100 mil hab.]
    U --> Q5[Q5 perfil do que é instalado]
    P[pedidos<br/>janela 2022] --> Q3[Q3 prazos por distribuidora]
    P --> Q4[Q4 motivos de rejeição por região]
    IBGE[população IBGE] --> Q2
```
