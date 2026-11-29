# Dicionário da Gold (Parte 2)

Gold em `/datalake/gold/<tabela>` (Parquet). As tabelas estão registradas no catálogo Hive como `gold.<tabela>`. É gerada por `spark/gold.py` a partir da Silver do HDFS. Diagrama: `warehouse/modelo.dbml`; para exportar a imagem, cole o arquivo no dbdiagram.io. As contagens vêm de `reports/gold_validacao.csv` (snapshot de pedidos de 28/10/2026 e de usinas de 27/11/2026).

## Modelo

Constelação com dois processos de negócio, que compartilham as dimensões conformadas de tempo, município, distribuidora, geração e modalidade:

- **Conexão de usinas** (`fato_usina`): 1 linha = 1 usina de micro ou minigeração distribuída conectada. É a série longa (desde 2012) e a base de Q1, Q2, Q5 e das consultas novas.
- **Pedidos de conexão** (`fato_pedido`): 1 linha = 1 pedido de conexão (distribuidora + protocolo, na foto mais recente). A base só é completa na janela de 07/01/2022 a 07/01/2023, onde estão Q3 e Q4.

Toda dimensão tem chave substituta inteira. A chave `-1` é reservada para "não informado", então nenhum fato fica sem dimensão. As chaves seguem a ordem do valor natural e não mudam entre reexecuções com os mesmos dados.

## Por que o DW fica na Gold e não em tabelas externas sobre a Silver

- A Silver está no grão da fonte, com texto livre e flags de qualidade. Montar a estrela sobre ela exigiria refazer as junções e as chaves substitutas em toda consulta.
- Na Gold, as chaves são calculadas uma vez. Os fatos ficam só com inteiros e medidas, e as consultas leem menos colunas.
- A Gold é exatamente o que vai para o Supabase e o MongoDB. Com um artefato único, os três ambientes devolvem os mesmos números.
- O catálogo Hive aponta para os mesmos Parquet (`CREATE TABLE ... USING parquet LOCATION`). O SQL continua disponível sem duplicar dados.

## Fatos

### fato_usina (4.749.357 linhas)

| Coluna | Tipo | Descrição | Aditividade |
|---|---|---|---|
| id_usina | string | `CodEmpreendimento` da ANEEL (chave natural, degenerada) | — |
| sk_tempo | int | data de conexão (`yyyyMMdd`; -1 = sem data, 1.217 usinas) | — |
| sk_municipio, sk_distribuidora, sk_classe, sk_geracao, sk_modalidade | int | chaves das dimensões | — |
| tipo_pessoa | string | PF, PJ ou ignorado (degenerada; CPF/CNPJ nunca chega à Gold) | — |
| potencia_kw | double | potência instalada | aditiva |
| qtd_uc_recebe_credito | int | unidades consumidoras que recebem crédito | aditiva |
| qtd_usinas | int | sempre 1; soma = contagem de usinas | aditiva |

### fato_pedido (1.696.613 linhas)

Exclui os protocolos ambíguos, como na Parte 1.

| Coluna | Tipo | Descrição | Aditividade |
|---|---|---|---|
| id_pedido | string | `distribuidora|protocolo` (degenerada) | — |
| sk_tempo | int | data de solicitação | — |
| sk_tempo_conexao | int | data de conexão (`DatInj`), segunda função da `dim_tempo` | — |
| sk_municipio, sk_distribuidora, sk_geracao, sk_modalidade, sk_situacao | int | chaves das dimensões | — |
| potencia_kw | double | potência pedida | aditiva |
| dias_ate_conexao | int | dias entre solicitação e conexão | não aditiva (mediana, média) |
| atrasado | boolean | conexão depois da data limite (`DatLim`) | não aditiva (taxa) |
| dentro_da_janela | boolean | solicitação entre 07/01/2022 e 07/01/2023 | — |
| qtd_pedidos | int | sempre 1 | aditiva |

## Dimensões

| Tabela | Linhas | Colunas | Observação |
|---|---|---|---|
| dim_tempo | 5.389 | sk_tempo, data, ano, mes, trimestre, nome_mes, ano_mes, pos_lei_14300 | grão diário, da menor à maior data dos dois fatos; `pos_lei_14300` = data ≥ 07/01/2023 |
| dim_municipio | 5.574 | sk_municipio, cod_ibge, nome, uf, regiao, lat, lon | malha IBGE 2022 (geobr), com centroide calculado em CRS de área igual; códigos fora da malha viram "desconhecido" |
| dim_distribuidora | 135 | sk_distribuidora, sigla | siglas dos dois processos (pedidos e usinas não usam a mesma grafia; ver limitações da Parte 1) |
| dim_classe_consumo | 71 | sk_classe, classe_consumo, subgrupo_tarifario | só usinas |
| dim_geracao | 24 | sk_geracao, fonte_geracao, porte, classe_gd | `classe_gd` micro ≤ 75 kW < mini; pedidos não têm porte |
| dim_modalidade | 6 | sk_modalidade, modalidade | conformada |
| dim_situacao | 185 | sk_situacao, situacao, status, motivo_situacao, necessidade_obras | só pedidos |

## Tabela de apoio

| Tabela | Linhas | Colunas | Observação |
|---|---|---|---|
| populacao_municipio_ano | 27.855 | sk_municipio, ano, populacao | IBGE 2021–2025; semiaditiva: soma entre municípios do mesmo ano, nunca entre anos |

## Agregados (indicadores principais)

| Tabela | Linhas | Grão | Métricas |
|---|---|---|---|
| agg_usinas_mes_uf | 3.644 | mês × UF | qtd_usinas, potencia_kw |
| agg_potencia_per_capita_uf_ano | 135 | ano (2021–2025) × UF | potencia_acumulada_kw (até o fim do ano), populacao, kw_por_100k_hab |
| agg_prazo_distribuidora | 92 | UF × distribuidora, janela de 2022 | qtd_pedidos, mediana_dias, taxa_atraso |

## As 10 consultas (`warehouse/queries.sql`)

| Nome | Pergunta |
|---|---|
| q01_conexoes_mensais | Q1: houve corrida antes da Lei 14.300? Usinas conectadas por mês |
| q02_potencia_per_capita_uf | Q2: kW por 100 mil hab. por UF |
| q03_prazo_distribuidora | Q3: mediana de dias até a conexão e taxa de atraso por distribuidora (janela de 2022) |
| q04_motivos_regiao | Q4: 3 motivos de situação mais frequentes por região (janela de 2022) |
| q05_perfil_classe_regiao | Q5: potência mediana por classe de consumo e região |
| q06_crescimento_anual_uf | nova: crescimento anual da potência por UF, 2015–2025 |
| q07_top_municipios_per_capita | nova: 20 municípios com mais kW por habitante (população > 20 mil) |
| q08_participacao_modalidade_ano | nova: participação das modalidades (autoconsumo, compartilhada etc.) por ano |
| q09_porte_fonte_regiao | nova: micro × mini e fonte de geração por região |
| q10_tipo_pessoa_uf | nova: pessoa física × jurídica por UF |

Parâmetros: `:ano_ini`, `:ano_fim` e `:uf`, com NULL = todos. O SQL é padrão (`PERCENTILE_CONT ... WITHIN GROUP`, janelas e `COALESCE`), então o mesmo texto roda no Spark SQL e no PostgreSQL. As saídas da execução de referência estão em `data/results/spark/` e `reports/consultas_spark.csv`.
