# Camada de serviço: recorte e comparação dos modelos (Parte 2, Etapa 4)

Os números vêm de `reports/recorte_servico.csv`, `reports/cargas.csv`, `reports/supabase_tamanho.csv`, `reports/mongodb_tamanho.csv`, `reports/validacao_servicos.csv` e dos planos em `reports/supabase_explain.txt` e `reports/mongodb_explain.txt`. As linhas `nuvem` foram medidas no Supabase (us-east-2) e no MongoDB Atlas M0 (sa-east-1).

## Recorte publicado nos dois bancos

| Tabela | Gold | Recorte | Critério |
|---|---|---|---|
| fato_usina | 4.749.357 | 475.252 | amostra estratificada de 10% por UF × ano de conexão × classe GD |
| fato_pedido | 1.696.613 | 169.805 | amostra estratificada de 10% por UF × distribuidora × ano × janela de 2022 |
| 7 dimensões, população, 3 agregados | — | completas | sem corte |

### Por que uma amostra estratificada

O primeiro plano previa a `fato_pedido` completa e só os anos mais recentes da `fato_usina`. A medição derrubou esse plano. Com as duas fatos carregadas no Postgres e no MongoDB locais, cada documento de usina ocupou ~480 B no Mongo, e cada pedido ~650 B, contando dados e índices. Só a `fato_pedido` passaria de 1 GB, e um único ano de usinas (2025, 913 mil) daria ~440 MB. A meta é ~400 MB por serviço e o recorte precisa ser igual nos dois bancos, então quem define o tamanho é o Mongo. No Postgres, as mesmas linhas ocupam cerca de um terço.

Foram consideradas três opções:

- **Período recente exato** (2º semestre de 2025 e um trimestre da janela de pedidos): os números ficariam exatos, mas Q1 (corrida antes da Lei 14.300), Q6 (crescimento anual) e Q8 (modalidade por ano) perderiam o sentido.
- **Algumas UFs completas:** a série seria mantida, mas a comparação entre UFs e regiões (Q2, Q4, Q9) ficaria parcial.
- **Amostra estratificada de 10% (escolhida):** todos os anos, UFs, classes e distribuidoras continuam representados na mesma proporção da Gold. Mediana, taxa de atraso, participação e forma das séries são preservadas. Só as somas absolutas (quantidade de usinas, kW, kW per capita) ficam em ~1/10.

Como a amostra é feita:

- Em cada estrato, as linhas são ordenadas pelo hash do id (`xxhash64`) e o job fica com as primeiras ⌈10%⌉. A amostra sai a mesma em toda execução e não depende do particionamento.
- Um estrato pequeno sempre fica com pelo menos 1 linha.
- O código está em `spark/serving_cut.py`.

Para não mostrar total errado, os totais nacionais do painel vêm dos três agregados, que estão completos nos dois bancos: série mensal por UF, potência per capita por UF e ano e prazo por distribuidora. As fatos amostradas servem para filtro, detalhamento e distribuições. Na Q3 com o filtro de ≥ 1.000 pedidos, só aparecem as distribuidoras com ≥ ~10 mil pedidos na base completa (28 no recorte contra 39 na Gold).

## Tamanho e carga

| | Supabase (PostgreSQL 17) | MongoDB Atlas M0 |
|---|---|---|
| Tamanho total | 135 MB (`pg_database_size`) | 346 MB (dataSize 311 + índices 34; 53 MB comprimido em disco) |
| Maior objeto | fato_usina 86 MB (36 de dados + 49 de índices) | usinas 207 MB de dados + 25 de índices |
| Tempo de carga do recorte | 74 s (COPY; índices e views 8 s) | 484 s (`insert_many` em lotes de 10 mil) |
| Mesma carga no container local | 36 s | 20 s |

- **Por que o Mongo ocupa mais:** cada documento repete o nome dos campos e o texto das dimensões embutidas (município, classe, fonte, modalidade e situação). No esquema estrela, cada fato guarda só chaves inteiras.
- **Por que a carga no Atlas é mais lenta:** os documentos são ~3x maiores e o M0 é um cluster compartilhado, com limite de operações por segundo.

## Comparação Spark SQL × Supabase × MongoDB

| Critério | Spark SQL (Gold no HDFS) | Supabase (relacional) | MongoDB Atlas (documentos) |
|---|---|---|---|
| Modelagem | constelação em Parquet e catálogo Hive | mesma constelação no schema `dw`, com PK/FK, `smallint`/`integer`/`numeric`/`date` e materialized views dos agregados | `usinas` e `pedidos` desnormalizadas, com as dimensões embutidas; `populacao` à parte, referenciada por `cod_ibge` + `ano`; agregados como coleções |
| Linguagem | SQL padrão | o mesmo SQL; só muda o prefixo `gold.`→`dw.` e os parâmetros `%(x)s` com cast explícito | pipelines de agregação em Python (`mongodb/pipelines.py`) |
| Facilidade das 10 consultas | todas diretas | todas diretas (texto quase idêntico) | as 10 saem, mas a mediana exata pede `$push` + `$sortArray` (o `$median` do Mongo é aproximado); o top 3 por região (Q4) pede agrupar e numerar à mão; o `$sum` devolve 0 onde o SQL devolve NULL; os joins com população viram `$lookup` |
| Índices | não tem (partições e estatísticas do Parquet) | FK das fatos, `(sk_tempo, sk_municipio)`, `dim_tempo(ano)`, `dim_municipio(uf)` | `{tempo.ano, local.uf}` nas duas fatos, `{local.regiao, geracao.classe_gd}`, `{distribuidora}`, `{cod_ibge, ano}` único |
| Plano (default) | — | Q1 em 253 ms, Q3 em 177 ms, Q7 em 272 ms (`EXPLAIN ANALYZE`) | Q1 e Q6 usam `IXSCAN` em `{tempo.ano, local.uf}`, mas examinam 80–88% dos documentos (~3 s no M0) |
| Acesso do painel | — | usuário `dashboard`: só `USAGE` e `SELECT` em `dw` | usuário `dashboard`: papel `read` no banco |
| Limitações | precisa do cluster ligado | Free pausa após 7 dias sem uso; 500 MB | M0 tem 512 MB e vazão limitada; documento grande custa espaço |

Validação: as 10 consultas rodaram no Spark sobre o mesmo recorte (`data/serving/`), no Supabase e no Atlas, com os parâmetros padrão. Todas bateram, com tolerância relativa de 1e-6 e NULL = NULL (`reports/validacao_servicos.csv`).

Os tempos acima são de execuções isoladas. A comparação de desempenho com repetições fica nos experimentos E9–E12 (`benchmarks/`). O Supabase está em us-east-2 e o Atlas em sa-east-1, então a latência de rede até cada um é diferente e entra separada nos benchmarks.
