---
title: "Geração distribuída no Brasil: do CSV da ANEEL ao data warehouse em nuvem"
subtitle: "Projeto Final — Partes 1 e 2"
author: "Aluno: Jorge Daniel Ristow de Camargo — RA 2521679"
date: "30/11/2026"
---

**Disciplina:** Introdução a Big Data e Data Analytics · **Instituição:** Universidade Tecnológica Federal do Paraná - UTFPR

# 1. Resumo

**Problema.** A geração distribuída (GD) solar explodiu no Brasil, e a Lei 14.300/2022 mudou as regras de compensação a partir de 2023. Este projeto mede:

- a resposta do mercado à lei;
- onde a GD se concentra, em proporção à população;
- quanto as distribuidoras demoram para conectar.

**Base.** Dados abertos da ANEEL: 58,2 milhões de linhas de pedidos de conexão, 4,7 milhões de usinas e os dados técnicos fotovoltaicos, num total de 17,6 GB em CSV. Eles são cruzados com a população e as malhas do IBGE.

**Arquitetura.**

- **Parte 1:** pipeline em PySpark local.
- **Parte 2:** a mesma base vai para um cluster Hadoop/YARN/Spark em Docker, com camadas Bronze, Silver e Gold no HDFS. A Gold é modelada como constelação.
- **Serviço:** o recorte da Gold é publicado no Supabase (PostgreSQL) e no MongoDB Atlas, e consumido por um painel Streamlit.

**Três conclusões:**

1. **Distribuído compensa com volume, não com máquina.** Numa máquina só, o Spark em `local[4]` foi o mais rápido em todos os tamanhos. O cluster YARN foi ~30% mais lento, e o pandas não processou a base inteira, porque estourou a memória. Formato (Parquet: 3× mais rápido e 6% do tamanho) e modelagem (Gold: 2,1× mais rápida que a Silver) pesaram mais que o número de executores (speedup de só 2,0× com 4).
2. **Para o painel, o relacional serve melhor.** Sobre o mesmo recorte, o Postgres processou as 10 consultas em 40–800 ms, o MongoDB em 160–2.400 ms e o Spark em 1,8–17 s. O Mongo também ocupou 2,6× mais espaço. A rede pesou tanto quanto o motor: ~176 ms até o Supabase (EUA) e ~28 ms até o Atlas (São Paulo).
3. **No domínio:**
   - as conexões cresceram 81% em 2022, na corrida antes da lei, e passaram de 900 mil por ano em 2024–2025;
   - a GD per capita se concentra no Centro-Oeste e no Sul (MT tem 7,8× o Amazonas);
   - o prazo de conexão varia muito: a Energisa MS tem mediana de 165 dias, contra 40 da mediana das distribuidoras.

# 2. Contexto e perguntas de pesquisa

**Pergunta central:** para esta base e estas consultas, quando vale a pena usar processamento distribuído, e qual modelo de armazenamento, relacional ou de documentos, serve melhor ao consumo analítico?

Perguntas de domínio da Parte 1 (Q1–Q5) e novas da Parte 2 (Q6–Q10), todas em `warehouse/queries.sql`:

| # | Pergunta |
|---|---|
| Q1 | Houve corrida de conexões antes da Lei 14.300 (2021–2025)? |
| Q2 | Quais UFs têm mais potência por 100 mil habitantes? |
| Q3 | Quais distribuidoras demoram mais para conectar, e qual a taxa de atraso (pedidos de 2022)? |
| Q4 | Quais os principais motivos de não aceitação, por região? |
| Q5 | Qual a potência típica por classe de consumo e região? |
| Q6 | Como cresceu a potência conectada por UF ano a ano (série desde 2012)? |
| Q7 | Quais municípios (acima de 20 mil hab.) têm mais potência per capita? |
| Q8 | Como mudou a participação das modalidades (local, remoto, compartilhada)? |
| Q9 | Como se dividem micro × minigeração e fonte por região? |
| Q10 | Qual a participação de pessoa física × jurídica por UF? |

# 3. Parte 1 resumida

**Fontes.** As fontes são a ANEEL (licença ODbL) e o IBGE:

- **ANEEL:** pedidos de conexão MMGD (5 ZIPs regionais), empreendimentos de GD e informações técnicas fotovoltaicas;
- **IBGE:** SIDRA 6579 (estimativas de população) e 4709 (Censo 2022), mais as malhas do `geobr`.

A coleta (`src/coleta.py`) é automática, com retentativas e metadados por arquivo. Os formatos são CSV com `;` em UTF-8, ZIP e o JSON da API do IBGE. Não há DBC nem arquivo de largura fixa, e o layout não muda entre regiões.

| Base | Linhas | CSV | Parquet |
|---|---:|---:|---:|
| Pedidos de conexão (5 regiões) | 58.229.236 | 15,4 GB | 0,84 GB |
| Usinas de GD | 4.749.357 | 1,56 GB | 0,11 GB |
| Técnicas fotovoltaicas | 4.748.453 | 0,65 GB | 0,11 GB |
| **Total** | **67.727.046** | **17,6 GB** | **1,06 GB** |

**Problemas de qualidade e decisões.** A EDA encontrou 14 problemas, e o tratamento registra 42 decisões em `reports/log_limpeza.csv`, cada uma com as linhas antes, depois e afetadas. As principais:

- **Grão dos pedidos:** cada pedido se repete em até 49 fotos mensais, com 34 linhas por protocolo em média. Um pedido passa a ser (distribuidora, protocolo) na foto mais recente, e as 58,2 milhões de linhas viram 1,7 milhão de pedidos.
- **Protocolos ambíguos:** os que estão em notação científica (10.988) ficam fora das contagens.
- **Datas:** as impossíveis (ano 222 ou 9999) são anuladas. Quando uma etapa vem antes da solicitação, a duração fica nula, nunca negativa.
- **Potência:** valores ≤ 0 ou > 5.000 kW são anulados, e os outliers por classe só recebem marcação.
- **Rótulos:** classe, fonte e modalidade são padronizados.
- **LGPD:** CPF/CNPJ e nome do titular são descartados. Na usina sobra só `tipo_pessoa` (PF/PJ).

**Pendências da fonte.**

- O CSV de pedidos tem 22,4 milhões de linhas a mais que o Parquet publicado pela própria ANEEL, e a diferença segue sem explicação. Adotamos o CSV.
- As siglas das distribuidoras diferem entre pedidos e usinas: só 21 aparecem nas duas bases.

**Achados da EDA.**

- Houve corrida antes da Lei 14.300: o pico mensal foi em 01/2023, com 104,6 mil conexões.
- O potencial per capita é maior no Centro-Oeste e no Sul.
- A mediana nacional de prazo é boa (38 dias), mas algumas distribuidoras passam de 100 dias.
- Os motivos de não aceitação mudam por região.
- A usina industrial típica é 4× a residencial.

O benchmark da Parte 1 já indicava o caminho da Parte 2: o Parquet reduziu o volume em 94% e foi 3,3× mais rápido no Spark.

> A tabela usa os snapshots da Parte 2: pedidos de 28/10/2026 e usinas de 27/11/2026. Os achados da EDA vêm da Parte 1 (usinas de 10/11/2026), e os resultados da seção 7 já usam o snapshot novo.

# 4. Arquitetura da Parte 2

![Fluxo: fonte oficial → Bronze → Silver → Gold no HDFS → Supabase e MongoDB Atlas → painel Streamlit](figuras/p2_arquitetura.png){width=95%}

**Ambiente.** Tudo roda num notebook com Ryzen 5 3500U (4 núcleos físicos, 8 threads), 17 GB de RAM e SSD, em Docker Compose. Uma única imagem própria (`docker/Dockerfile`) traz Hadoop 3.4.1, Spark 4.0.1, Java 17 e Python 3.12.

| Papel | Configuração |
|---|---|
| HDFS | 1 NameNode, 2 DataNodes, replicação 2, blocos de 128 MB |
| YARN | 1 ResourceManager, 2 NodeManagers de 2.560 MB e 4 vcores cada |
| Spark | cliente com driver de 2 GB. Executores dos jobs: 1 GB + 384 MB e 1 núcleo. Executores dos benchmarks: 512 MB + 384 MB |
| Catálogo | Hive Metastore (Derby) com o banco `gold` |
| Monitoramento | Spark History Server (event log no HDFS) e UIs do HDFS e do YARN |

**Camadas.**

| Camada | Local | Conteúdo e regras |
|---|---|---|
| Bronze | `/datalake/bronze/<tema>/ano=<snapshot>/` | 7 CSVs intocados (17,6 GB, 67,7 milhões de linhas). `hdfs/ingest.py` registra SHA-256, bytes, linhas e data em `reports/ingestao_bronze.csv` e só reenvia o que mudou |
| Silver | `/datalake/silver/{pedidos,usinas}` | Parquet particionado por UF, tipado e limpo pelo job `spark/silver.py` no YARN. Reproduz exatamente a Silver da Parte 1: 1.707.601 pedidos e soma de potência idêntica, com 100% das 111 verificações ok |
| Gold | `/datalake/gold/` + catálogo `gold` | Constelação (seção 5), gerada por `spark/gold.py`. Linhas e potência batem com a Silver, sem chaves órfãs |
| Serviço | Supabase `dw` e Atlas `dw_geracao_distribuida` | Recorte da Gold (seção 6), consumido pelo painel |

**Onde o tempo foi gasto.** Segundo o History Server, o job Silver levou 43 min.

- O estágio mais caro foi a deduplicação dos pedidos, que lê 15,4 GB de CSV e gera 6,5 GB de shuffle em 116 tarefas.
- Com executores de 1 GB, esse shuffle transborda para o disco.
- O plano (`explain`) mostra:
  - a poda de partição por UF (`PartitionFilters`);
  - o join com a população por broadcast (`BroadcastHashJoin`);
  - os `Exchange` antes das funções de janela.

# 5. Modelo dimensional

![Modelo em constelação da Gold (desenhado a partir de `warehouse/modelo.dbml`)](figuras/p2_modelo_dimensional.png){width=95%}

**Fatos.** São duas fatos no grão de evento. O DW fica na Gold, e não em tabelas externas sobre a Silver, porque o E8 mostrou que isso deixa as consultas 2,1× mais rápidas, e porque o mesmo artefato vai para os dois bancos.

| Fato | Grão | Linhas | Medidas |
|---|---|---:|---|
| `fato_usina` | 1 usina conectada | 4.749.357 | potência (kW), UCs que recebem crédito, `qtd_usinas` = 1 |
| `fato_pedido` | 1 pedido (distribuidora + protocolo) | 1.696.613 | potência, dias até a conexão, flags `atrasado` e `dentro_da_janela`, `qtd_pedidos` = 1 |

**Dimensões conformadas.** Todas têm chave substituta inteira, e a chave `-1` significa "não informado", para nenhum fato sumir num join.

| Dimensão | Linhas | Atributos |
|---|---:|---|
| `dim_tempo` | 5.389 | data, ano, mês, trimestre, ano_mes, `pos_lei_14300` |
| `dim_municipio` | 5.574 | código IBGE, nome, UF, região, lat/lon |
| `dim_distribuidora` | 135 | sigla |
| `dim_classe_consumo` | 71 | classe, subgrupo tarifário |
| `dim_geracao` | 24 | fonte, porte, classe GD (micro/mini) |
| `dim_modalidade` | 6 | local, remoto, compartilhada, EMUC |
| `dim_situacao` | 185 | situação, status, motivo, obras (só pedidos) |

**Outras tabelas:**

- a ponte `populacao_municipio_ano`, com 27.855 linhas, cruza com o IBGE e permite as taxas per capita;
- 3 agregados: série mensal por UF, potência per capita por UF e ano, e prazo por distribuidora;
- o dicionário completo está em `warehouse/dicionario_gold.md`.

# 6. Camada de serviço

**Recorte e justificativa.** Os planos gratuitos dão ~500 MB por serviço. A medição no MongoDB, carregado localmente, mostrou ~480 B por usina e ~650 B por pedido, contando dados e índices. Só a `fato_pedido` completa passaria de 1 GB, e um único ano de usinas daria ~440 MB. O recorte precisa ser igual nos dois bancos, então quem define o tamanho é o Mongo. Foram avaliadas três opções:

- **Período recente:** quebra as séries de Q1, Q6 e Q8.
- **Algumas UFs completas:** quebra a comparação entre regiões de Q2, Q4 e Q9.
- **Amostra estratificada de 10% (escolhida):**
  - usinas estratificadas por UF × ano × classe GD; pedidos por UF × distribuidora × ano × janela;
  - todos os estratos continuam representados na mesma proporção;
  - medianas, taxas e participações são preservadas, e só as somas ficam em ~1/10;
  - os totais nacionais do painel vêm dos agregados, que vão completos para os dois bancos;
  - a amostra é determinística: ordena pelo `xxhash64` do id dentro de cada estrato (`spark/serving_cut.py`).

| | Supabase (PostgreSQL 17, us-east-2) | MongoDB Atlas M0 (sa-east-1) |
|---|---|---|
| Linhas / documentos | 475.252 usinas + 169.805 pedidos + dimensões e agregados completos | os mesmos 676.783 |
| Tamanho | 135 MB (`pg_database_size`) | 346 MB (311 de dados + 34 de índices; 53 MB comprimidos) |
| Carga | 74 s com `COPY` (índices e views: 8 s) | 484 s com `insert_many` em lotes de 10 mil |

**Supabase.**

- O schema `dw` (`supabase/schema.sql`) tem chave primária em cada dimensão e chaves estrangeiras nas fatos.
- Os tipos são `smallint`, `integer`, `numeric(12,3)` e `date`.
- Os índices cobrem as FKs, `(sk_tempo, sk_municipio)`, `dim_tempo(ano)` e `dim_municipio(uf)`.
- Há 3 materialized views.
- O painel acessa com o usuário `dashboard`, que tem só `USAGE` e `SELECT` em `dw`. O `EXPLAIN ANALYZE` mostra Q1 em 253 ms usando os índices.

**MongoDB Atlas.** As coleções `usinas` e `pedidos` são desnormalizadas:

```json
{"_id": "GD.PR.123", "tempo": {"ano": 2024, "ano_mes": "2024-03", ...},
 "local": {"municipio": "Palotina", "uf": "PR", "regiao": "Sul", "cod_ibge": "4117909"},
 "geracao": {"fonte": "SOLAR", "classe_gd": "micro"}, "classe": {...},
 "modalidade": "GERACAO LOCAL", "distribuidora": "COPEL-DIS", "potencia_kw": 8.2}
```

- **Embutido:** as dimensões, porque são pequenas, imutáveis e sempre lidas junto com o fato.
- **Referenciado:** a população fica em uma coleção à parte, ligada por `cod_ibge` + `ano`. Ela varia por ano, e embutir copiaria a mesma série em milhões de documentos.
- **Agregados:** viram coleções próprias.
- **Índices compostos:** `{tempo.ano, local.uf}`, `{local.regiao, geracao.classe_gd}` e `{distribuidora}`. O `explain` confirma o `IXSCAN` na Q1.

**Comparação relacional × documentos.**

| Critério | Supabase | MongoDB Atlas |
|---|---|---|
| Portar as 10 consultas | o mesmo SQL do Spark; só muda o prefixo do schema e os parâmetros | 10 pipelines em `mongodb/pipelines.py`. A mediana exata pede `$push` + `$sortArray`; o top 3 por região, agrupar e numerar à mão; o `$sum` devolve 0 onde o SQL dá NULL |
| Espaço | chaves inteiras: 2,6× menor | nomes de campos e dimensões repetidos em cada documento |
| Processamento (E9/E10) | 40–800 ms | 160–2.400 ms |
| Ponto forte | joins e agregações sobre a estrela | leitura de um documento completo, sem join, e esquema flexível |

**Validação.** As 10 consultas dão o mesmo resultado no Spark (sobre o mesmo recorte), no Supabase e no Atlas, com tolerância relativa de 1e-6 (`reports/validacao_servicos.csv`).

# 7. Resultados analíticos

![](figuras/p2_analise_01_serie_anual.png){width=90%}

**Q1 e Q6. A série longa mostra a corrida antes da lei e a retomada depois.**

- **Antes da lei:** de 2012 a 2018 houve menos de 40 mil conexões por ano. Em 2021 foram 447 mil, e em 2022, 809 mil, um salto de 81%. Quem protocolasse o pedido até 7/1/2023 mantinha as regras antigas até 2045, e o pico mensal foi em 01/2023, com 104,6 mil conexões.
- **Depois da lei:** em 2023 o ritmo caiu para 696 mil, mas a expansão voltou: 915 mil em 2024 e 913 mil em 2025.
- **Por UF:** SP, MG e PR concentram a potência nova. O PR teve o pico em 2021–2022, e SP em 2024.

![](figuras/p2_analise_02_mapa_per_capita.png){width=62%}

**Q2 e Q7. Proporcionalmente à população, a GD é do agronegócio.**

- **Por UF:** MT tem 76 mil kW por 100 mil habitantes, MS 61 mil e PR 54 mil. O Amazonas (9,8 mil) e o Rio de Janeiro (10,7 mil) ficam no fim.
- **Por município:** 13 dos 20 municípios com mais potência per capita estão no Paraná, a maioria no oeste do estado, como Santa Helena, Palotina e Marechal Cândido Rondon.
- **Mapa interativo:** a evolução de 2021 a 2025 está em `reports/figuras/p2_mapa_interativo.html`.

![](figuras/p2_analise_05_modalidade.png){width=90%}

**Q8. O modelo de negócio mudou.** A geração local caiu de 87% das conexões (2015) para 69–73% (2023–2025). O autoconsumo remoto, em que a usina fica longe da unidade que recebe o crédito, ocupou o espaço, com ~30%. A geração compartilhada segue abaixo de 1%.

**Q3. O prazo depende da distribuidora.**

- **Mediana:** a mediana das distribuidoras é de 40 dias, mas a Energisa MS leva 165 (4,1×) e a Equatorial MA, 127.
- **Atraso:** 7,7% dos pedidos conectados passaram da data-limite. Na Energisa MS, foram 59%.

**Q4. Os motivos mudam por região.**

- **Sudeste e Sul:** predomina documentação incorreta (63% e 61%).
- **Norte:** predomina documentação incompleta (56%).
- **Centro-Oeste e Nordeste:** predominam outras não conformidades.

**Q5, Q9 e Q10. Perfil das usinas.**

- **Porte por classe:** a usina residencial típica tem 5–7 kW, e a industrial de 13 a 40 kW, conforme a região.
- **Fonte e classe GD:** de 2021 a 2025, a solar responde por praticamente toda a potência, e a microgeração por 99,6% das usinas.
- **Tipo de pessoa:** pessoas jurídicas são 4–14% das usinas, mas 17–49% da potência.

**Painel Streamlit.**

- **Endereço:** [link do Community Cloud]. Código em `app/streamlit_app.py`.
- **Barra lateral:**
  - a fonte (Supabase ou Atlas), com números iguais nas duas;
  - os filtros de período, região/UF e classe GD, aplicados no `WHERE` e no `$match`.
- **Páginas:**
  - **Visão geral:** 4 indicadores (`st.metric`) e a série mensal;
  - **Análises:** 2 mapas coropléticos com taxas (kW por 100 mil hab. e % de pedidos com atraso) e mais 5 gráficos;
  - **Desempenho:** gráficos tirados do `benchmarks/resultados.csv`.
- **Tempo e cache:** cada página mostra o tempo de cada consulta e a fonte usada. Há cache com `st.cache_data` (ttl de 1 h) e conexões reutilizadas com `st.cache_resource`.

<!-- capturas do painel: salvar em reports/figuras/painel_visao_geral.png e painel_analises.png e descomentar
![Painel: visão geral](figuras/painel_visao_geral.png){width=90%}

![Painel: análises com mapa](figuras/painel_analises.png){width=90%}
-->

# 8. Testes de desempenho

**Protocolo.**

- Cada configuração roda 6 vezes. A primeira execução é fria e fica fora da mediana.
- Cada execução abre uma sessão Spark nova. O cache do SO não é limpo, porque exige root, e isso está registrado em `hardware.json`.
- O tempo é medido com `perf_counter` dentro do job. Memória, CPU, tarefas e shuffle vêm da API REST do Spark.
- O pandas roda com teto de 6 GB. Falhas viram resultado.
- No total foram 695 execuções em `benchmarks/resultados.csv`. O plano está em `benchmarks/plano.md`, e a análise em `notebooks/05_benchmarks.ipynb`.

![](figuras/p2_desempenho_e1_tecnologias.png){width=78%}

**E1. Tecnologia × tamanho dos dados.**

- **Hipótese:** o pandas ganharia nas frações pequenas e estouraria a memória na base inteira. Ela se confirmou só em parte:
  - o pandas falhou nas 6 execuções da base inteira, porque usa ~8× o tamanho do arquivo em RAM (4,3 GB para 50%);
  - mas ele não ganhou nem na fração de 10%: o Spark `local[4]` levou 14,9 s contra 17,8 s, porque usa 4 núcleos (CPU de 210–350%) contra 1.
- **Cluster YARN:** foi ~30% mais lento que o `local[4]` (94,6 s × 73,0 s na base inteira). Ele divide os mesmos 4 núcleos e o mesmo disco e ainda paga a subida dos executores e a rede entre containers.
- **Memória:** o Spark ficou abaixo de 1,1 GB em qualquer fração.

![](figuras/p2_desempenho_e2_formatos.png){width=90%}

**E2 e E7. O formato importa mais que o cluster.**

- **E2 (tempo):** o CSV e o CSV gzip levam ~99 s.
  - O CSV lê 11,5 GB em 116 tarefas.
  - O gzip lê 1,3 GB, mas não é divisível: são 16 tarefas, uma por arquivo, e a descompressão ocupa a CPU.
  - O Parquet lê só as 3 colunas da consulta (~0,1 GB) e leva 32–33 s, 3× mais rápido.
- **E7 (espaço):** o Parquet zstd ocupa 673 MB, 5,9% do CSV (11,2 GB). O snappy ocupa 834 MB, e o gzip 1,3 GB. O zstd foi também o mais rápido de gravar.

**E3. Inferir o schema custa 2,6×** (92,9 s contra 35,9 s). A inferência lê o arquivo inteiro uma vez a mais, então a Silver usa schema explícito.

![](figuras/p2_desempenho_e4_speedup.png){width=60%}

**E4. Escalabilidade.**

- **Resultado:** com 2 executores, o speedup foi de 1,75× (eficiência de 87%). Com 4, foi de só 2,0× (50%).
- **Por quê:** a máquina tem 4 núcleos físicos, que também atendem o driver, os DataNodes e o YARN. Os dois DataNodes leem do mesmo SSD.
- **Conclusão:** a hipótese de speedup sublinear se confirmou. O ganho só cresceria com máquinas ou discos a mais.

**E5 e E6. Join e partição.**

- **E5:** o broadcast da população levou 11,4 s, contra 16,0 s do sort-merge, porque evita 38 MB de shuffle.
- **E6:** a poda de partição por UF funcionou, já que o Spark leu menos bytes. Mas o ganho no tempo foi pequeno (10,5 s × 12,0 s), porque a Silver de usinas é pequena e o custo de subir o job domina.

![](figuras/p2_desempenho_e8_silver_gold.png){width=85%}

**E8. Vale materializar a Gold.** As 10 consultas rodaram de 1,6× a 2,8× mais rápido na Gold (mediana de 2,1×). Sobre a Silver, cada consulta refaz joins, deduplicação e chaves. Na Gold, esse trabalho foi feito uma vez.

![](figuras/p2_desempenho_e9_e12_servicos.png){width=90%}

**E9 a E12. Spark SQL × Supabase × MongoDB sobre o recorte.**

- **Processamento, sem a rede:**
  - o Postgres foi o mais rápido nas 10 consultas (40–800 ms);
  - o Mongo levou de 160 a 2.400 ms: o `$group` varre documentos ~3× maiores, e mesmo com o índice examina 80–88% da coleção;
  - o Spark levou de 1,8 a 17 s, porque com 650 mil linhas o custo fixo do job domina.
- **Rede (E11):** a mediana foi de 176 ms até o Supabase (us-east-2) e 28 ms até o Atlas (sa-east-1). Por isso, no tempo do cliente, o Atlas se aproxima do Postgres nas consultas leves.
- **Condições:** todas as medições na nuvem foram feitas à noite.

# 9. Discussão e recomendação

**Para esta base**, de 17,6 GB brutos que viram 1–2 GB em Parquet:

- **Processamento distribuído:** só se justifica na limpeza inicial dos 58 milhões de linhas de pedidos, que não cabe no pandas. Mesmo aí, o Spark em modo local numa máquina de 16 GB resolve, e mais rápido que o YARN em containers. O cluster passa a compensar com dados maiores que a memória de uma máquina, com máquinas de verdade (discos e núcleos independentes) ou com tolerância a falhas. O custo é alto: ~2 GB de RAM só para os serviços, a configuração de memória do YARN e a depuração mais difícil.
- **Data warehouse na Gold:** compensa. As consultas ficam 2× mais rápidas, o SQL fica simples, e o mesmo artefato garante números iguais em todos os destinos. O custo é um job a mais e o espaço da Gold.
- **Bancos em nuvem:** para um painel analítico com filtros e agregações, o **Supabase** é a escolha. Ele é mais rápido no processamento, ocupa 2,6× menos espaço (o que, no plano gratuito, significa mais dados) e usa o mesmo SQL do DW. O **MongoDB Atlas** teve a menor latência (servidor no Brasil) e serve melhor para leituras de documento inteiro, como a ficha de uma usina ou de um pedido. Para agregações com mediana, joins e top N, ele exige pipelines bem mais longos.

**Formato:** use sempre Parquet com zstd. O ganho de 3× no tempo e de 17× no espaço supera o de qualquer configuração de cluster.

# 10. Limitações e trabalhos futuros

**Limitações.**

- **Cluster numa máquina só:** o E4 mede a disputa por núcleos e disco, não a escalabilidade real. O cache do SO não foi limpo entre as repetições.
- **Planos gratuitos:**
  - o Supabase Free pausa após 7 dias sem uso e tem 500 MB;
  - o Atlas M0 tem 512 MB e vazão limitada (a carga levou 8 min);
  - por isso só 10% das fatos foram publicadas, e as somas absolutas no painel saem dos agregados.
- **Região:** o Supabase ficou em us-east-2, porque o projeto foi criado lá, e isso soma ~150 ms em cada consulta. Em sa-east-1, a latência seria parecida com a do Atlas.
- **Variação na nuvem:** os serviços são compartilhados, e a variação entre execuções é maior.
- **Snapshot:** a ANEEL publica só a versão atual das bases. Reexecutar a coleta baixa dados mais novos, e os números mudam.
- **Pedidos:** cobrem só a janela de 2022. A divergência entre o CSV e o Parquet da ANEEL e as siglas de distribuidoras não harmonizadas continuam pendentes desde a Parte 1.

**Trabalhos futuros.**

- Rodar o cluster em 3 ou mais máquinas, ou num serviço gerenciado, para medir a escalabilidade real.
- Hospedar o snapshot com checksum, para os resultados serem reproduzíveis.
- Harmonizar as distribuidoras, para ligar pedido a usina.
- Prever o prazo de conexão e o risco de atraso por pedido.
- Testar o Supabase em sa-east-1 e o MongoDB com esquema híbrido (fato enxuta com referências).

# 11. Referências e fontes de dados

- ANEEL. *Relação de empreendimentos de Micro e Minigeração Distribuída* e *Informações técnicas fotovoltaicas*. Dados abertos, licença ODbL. https://dadosabertos.aneel.gov.br/dataset/relacao-de-empreendimentos-de-geracao-distribuida (snapshot de 27/11/2026).
- ANEEL. *Pedidos de conexão de MMGD* (5 regiões). https://dadosabertos.aneel.gov.br (snapshot de 28/10/2026).
- IBGE. SIDRA, tabelas 6579 (estimativas de população) e 4709 (Censo 2022). https://sidra.ibge.gov.br
- IPEA. `geobr`: malhas de UF (2020) e municípios (2022).
- Brasil. Lei nº 14.300, de 6 de janeiro de 2022 (marco legal da micro e minigeração distribuída).
- Documentação: Apache Hadoop 3.4, Apache Spark 4.0, PostgreSQL 17, MongoDB 8.0, Supabase e Streamlit.

**Anexos no repositório:** `notebooks/01`–`06` e `projeto_final.ipynb` (Parte 1), `benchmarks/resultados.csv`, `reports/comparacao_modelos.md`, `warehouse/dicionario_gold.md` e `reports/log_limpeza*.csv`.
