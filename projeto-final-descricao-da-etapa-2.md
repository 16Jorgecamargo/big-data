## Descrição do Projeto - Parte 2

Processamento distribuído com Spark e Hadoop, data warehouse em arquitetura medalhão publicado no Supabase e no MongoDB Atlas, painel em Streamlit e testes de desempenho.

Pré-requisito: Projeto - Parte 1 concluído (coleta, EDA, limpeza e visualizações).

Entrega final: notebook(s), relatório, link do painel Streamlit e apresentação das Partes 1 e 2 em 15 minutos.

## Apresentação

Na Parte 2, cada estudante leva a mesma base pública da Parte 1 para um ambiente de Big Data. A base passa a ser armazenada no HDFS, processada com Apache Spark, organizada em camadas Bronze, Silver e Gold e modelada como data warehouse. A camada Gold é então publicada em dois bancos de dados em nuvem, o Supabase (PostgreSQL, modelo relacional) e o MongoDB Atlas (modelo de documentos), e consumida por um painel interativo em Streamlit. Por fim, o estudante compara o desempenho das tecnologias usadas nas duas partes com testes controlados.

A pergunta central do projeto é: para esta base e estas consultas, quando vale a pena usar processamento distribuído, e qual modelo de armazenamento, relacional ou de documentos, serve melhor ao consumo analítico?

Os temas são os mesmos da Parte 1. Duração sugerida: 2 semanas.

|   Semana | Etapa                                 | Entregável parcial                                                                                       |
|----------|---------------------------------------|----------------------------------------------------------------------------------------------------------|
|        1 | Ambiente e ingestão (Bronze)          | Cluster/ambiente funcionando; dados brutos no HDFS; script de ingestão                                   |
|        2 | Processamento Spark (Silver)          | Pipeline de limpeza da Parte 1 reescrito em PySpark; Silver em Parquet particionado                      |
|        3 | Data warehouse (Gold)                 | Modelo dimensional desenhado e implementado; tabelas fato e dimensões                                    |
|        4 | DW em nuvem: Supabase e MongoDB Atlas | Esquema estrela no Supabase; modelo de documentos no MongoDB Atlas; scripts de carga; consultas portadas |
|        5 | Testes de desempenho                  | Plano de testes, scripts de benchmark e tabela de resultados brutos                                      |
|        6 | Visualizações e painel Streamlit      | Gráficos a partir da Gold; gráficos de desempenho; painel Streamlit publicado                            |
|        7 | Relatório e apresentação              | Notebook final, relatório integrado (Partes 1 e 2) e apresentação de 15 min                              |

O repositório da Parte 1 é ampliado com as pastas spark/, hdfs/, warehouse/, supabase/, mongodb/, app/ e benchmarks/. O README deve explicar como subir o ambiente e executar o pipeline completo, do download à camada Gold, à carga nos bancos em nuvem e à execução do painel.

## Arquitetura de referência

O fluxo de dados segue a arquitetura medalhão. Cada camada tem um papel definido. Bronze, Silver e Gold são gravadas em caminhos próprios do HDFS. A Gold é replicada para uma camada de serviço em nuvem, de onde o painel consome os dados.

| Camada               | Conteúdo                                             | Formato e local                                                                     | Regras                                                                         |
|----------------------|------------------------------------------------------|-------------------------------------------------------------------------------------|--------------------------------------------------------------------------------|
| Bronze               | Dados brutos exatamente como vieram da fonte         | Arquivos originais (CSV, ZIP, DBC convertido) em /datalake/bronze/<tema>/ano= AAAA/ | Nunca alterar; acrescentar data de ingestão e arquivo de origem                |
| Silver               | Dados limpos, tipados, padronizados e integrados     | Parquet particionado (ex.: por ano e UF) em /datalake/silver/                       | Aplicar todas as decisões do log de limpeza da Parte 1                         |
| Gold                 | Modelo dimensional e agregações prontas para consumo | Tabelas Parquet ou Hive/Spark SQL em /datalake/gold/                                | Esquema estrela documentado; métricas de negócio definidas                     |
| Serviço (relacional) | Esquema estrela da Gold e tabelas agregadas          | Supabase (PostgreSQL), esquema dw                                                   | Chaves primárias e estrangeiras, índices, acesso somente leitura para o painel |
| Serviço (documentos) | Gold desnormalizada e coleções de agregados          | MongoDB Atlas, banco dw_<tema>                                                      | Modelo de documentos justificado (embutir × referenciar), índices compostos    |

Fluxo: Fonte oficial → script de ingestão → HDFS Bronze → job Spark de limpeza → HDFS Silver → job Spark de modelagem → Gold (data warehouse) → carga no Supabase e no MongoDB Atlas → painel Streamlit, consultas SQL e pipelines de agregação.

O data warehouse pode ficar na camada Gold (recomendado) ou ser montado sobre a Silver com tabelas externas no Hive Metastore/Spark SQL. O estudante deve justificar a escolha no relatório.

Limite dos planos gratuitos. O plano Free do Supabase oferece 500 MB de banco por projeto e pausa projetos após 7 dias sem uso. O cluster gratuito do MongoDB Atlas (M0) tem limite fixo de 512 MB, somando dados e índices. Como a Gold completa provavelmente ultrapassa esses limites, a camada de serviço recebe as dimensões completas e um recorte da tabela fato (ex.: últimos anos, algumas UFs ou uma amostra estratificada), além das tabelas agregadas. O recorte deve ser o mesmo nos dois bancos e precisa ser descrito e justificado no relatório. Meta: ocupar no máximo cerca de 400 MB em cada serviço.

## Etapas do projeto

## Etapa 1: Ambiente e ingestão na camada Bronze

1. Montar o ambiente: Hadoop (HDFS + YARN) e Spark em Docker Compose, ou um cluster gerenciado (Google Dataproc, AWS EMR ou Azure HDInsight com créditos educacionais).
2. Documentar a configuração: número de nós, memória e núcleos por nó, versões de Hadoop, Spark e Java.
3. Adaptar o script de coleta da Parte 1 para gravar os dados brutos no HDFS, organizados por ano.
4. Verificar a replicação e a distribuição dos blocos (hdfs fsck) e registrar o tamanho total e o número de blocos.
5. Ampliar o volume se necessário: a base usada na Parte 2 deve ter no mínimo 50 milhões de linhas, somando anos, UFs ou fontes complementares.
6. Criar as contas gratuitas no Supabase e no MongoDB Atlas já nesta etapa, para resolver cedo problemas de acesso e de rede.

## Etapa 2: Processamento com Spark e camada Silver

1. Ler a Bronze com schema explícito (StructType), sem inferência automática, e comparar o tempo com a inferência.
2. Reimplementar todas as regras do log de limpeza da Parte 1 em PySpark: tipagem, decodificação de códigos, tratamento de ausentes, duplicados e outliers, variáveis derivadas.
3. Fazer a integração com a segunda fonte (ex.: população do IBGE) usando join e avaliar o uso de broadcast join para tabelas pequenas.
4. Implementar pelo menos uma transformação com Spark SQL e uma com a DataFrame API, e uma função de janela (ex.: média móvel, ranking por UF).
5. Gravar a Silver em Parquet particionado e justificar a chave de partição (cardinalidade, consultas mais frequentes).
6. Validar a Silver: contagem de linhas por partição, nulos por coluna e comparação dos totais com a base tratada da Parte 1 (os números devem bater).
7. Analisar o plano de execução (explain()) e a Spark UI de pelo menos um job, identificando estágios.

## Etapa 3: Data warehouse na camada Gold

1. Definir o processo de negócio e a granularidade da tabela fato (ex.: uma internação, um inscrito no ENEM, um voo).
2. Desenhar um esquema estrela com uma tabela fato e pelo menos quatro dimensões, incluindo obrigatoriamente uma dimensão de tempo e uma geográfica (município/UF/região).
3. Criar chaves substitutas nas dimensões e definir as medidas da fato (aditivas e não aditivas).
4. Registrar as tabelas no catálogo (Hive Metastore ou spark.catalog) para consulta via SQL.
5. Criar pelo menos três tabelas agregadas ou visões materializadas para os indicadores principais (ex.: taxa mensal por UF).
6. Escrever 10 consultas analíticas em SQL sobre a Gold, respondendo às perguntas de pesquisa da Parte 1 e a novas perguntas. Essas consultas serão reutilizadas no Supabase, no MongoDB Atlas e nos testes de desempenho.
7. Entregar o diagrama do modelo dimensional (draw.io, dbdiagram.io ou similar) e o dicionário da Gold.

## Etapa 4: Data warehouse em nuvem: Supabase e MongoDB Atlas

Nesta etapa, a Gold é publicada em dois bancos gerenciados com modelos de dados diferentes. O objetivo é comparar, com a mesma base e as mesmas perguntas, o modelo relacional (esquema estrela no PostgreSQL) e o modelo de documentos (MongoDB).

## 4.1 Supabase (PostgreSQL)

1. Criar um projeto no Supabase e guardar a string de conexão (preferencialmente a do pooler de conexões) em .env ou .streamlit/secrets.toml.
2. Escrever o DDL do esquema estrela em supabase/schema.sql, no esquema dw: dimensões com chave substituta como chave primária, tabela fato com chaves estrangeiras e tipos adequados (smallint, integer, numeric, date).
3. Criar índices nas chaves estrangeiras da fato e nas colunas mais usadas em filtros (ex.: ano, uf).
4. Carregar primeiro as dimensões e depois a fato. Use o Spark via JDBC (df.write.jdbc com batchsize ajustado) ou COPY com psycopg. Registre o tempo de carga.
5. Criar no PostgreSQL as tabelas agregadas ou visões materializadas (CREATE MATERIALIZED VIEW) equivalentes às da Gold.
6. Portar as 10 consultas analíticas para PostgreSQL em supabase/consultas.sql e executar EXPLAIN ANALYZE em pelo menos três delas.
7. Configurar o acesso do painel com um usuário somente leitura, ou habilitar Row Level Security com política apenas de SELECT caso use a API do Supabase.
8. Verificar o tamanho ocupado com pg\_database\_size e pg\_total\_relation\_size, registrando-o no relatório.

## 4.2 MongoDB Atlas
- Criar um cluster gratuito (M0), um usuário de banco somente leitura para o painel e outro com escrita para a carga, e configurar a lista de IPs de acesso.
- Projetar o modelo de documentos: no mínimo uma coleção de fatos desnormalizada, com os atributos das dimensões embutidos (ex.: {tempo: {ano, mes}, local: {municipio, uf, regiao}, ...}), e uma coleção de agregados. Justificar no relatório o que foi embutido e o que foi referenciado.
- Carregar os dados com pymongo (insert\_many em lotes) ou com o MongoDB Spark Connector, registrando o tempo de carga.
- Criar índices simples e compostos alinhados aos filtros mais usados (ex.: {"tempo.ano": 1, "local.uf": 1}) e verificar seu uso com explain().
- Reescrever pelo menos 6 das 10 consultas como pipelines de agregação ($match, $group, $project, $sort, $lookup quando necessário) em mongodb/pipelines.py.
- Validar os resultados: as consultas no MongoDB devem retornar os mesmos números que as do Supabase e do Spark SQL para o mesmo recorte.
- Verificar o tamanho ocupado (db.stats(): dados + índices) e registrá-lo no relatório.

## 4.3 Comparação dos modelos

Entregar uma tabela comparando Spark SQL (Gold no HDFS), Supabase e MongoDB Atlas em: modelagem, linguagem de consulta, facilidade de escrever as 10 consultas, tamanho ocupado, tempo de carga e limitações encontradas. Os tempos de consulta entram nos testes de desempenho.

## Etapa 5: Visualizações e painel em Streamlit

As visualizações da Parte 2 partem da camada Gold e se dividem em dois grupos. Visualizações analíticas (mínimo 6): novas perguntas que só a base ampliada permite responder (séries mais longas, mais UFs, cruzamentos com a segunda fonte), incluindo um mapa coroplético com taxas e uma visualização interativa. Visualizações de desempenho (mínimo 4): tempo por tecnologia e tamanho de dados (linhas com escala log), speedup em função do número de executores, tamanho em disco por formato, comparação de consultas na Silver × Gold e comparação Spark SQL × Supabase × MongoDB Atlas. Painel Streamlit: um aplicativo em app/streamlit\_app.py, publicado com Ngrok, com os seguintes requisitos:

1. Conexão com o Supabase e com o MongoDB Atlas, com um seletor na barra lateral para escolher a fonte de dados. Os números devem ser iguais nas duas fontes.
2. Pelo menos três filtros (ex.: período, UF/região e uma categoria do tema) aplicados na consulta ao banco, e não depois de trazer todos os dados.
3. Pelo menos três páginas ou abas: visão geral com indicadores (st.metric), análises (incluindo o mapa) e desempenho (gráficos a partir de benchmarks/resultados.csv).
4. Exibição na tela do tempo de resposta de cada consulta e da fonte usada.
5. Cache com st.cache\_data (com ttl) e conexões reutilizadas com st.cache\_resource.
6. Credenciais lidas de st.secrets. Os arquivos .env e secrets.toml devem estar no .gitignore.

As boas práticas da Parte 1 continuam valendo: título que expressa a conclusão, eixos com unidade, fonte no rodapé e paleta acessível.

## Protocolo experimental

1. Executar cada configuração pelo menos 5 vezes e reportar mediana e desvio-padrão, descartar a primeira execução (aquecimento) ou analisá-la à parte como execução "fria".
2. Medir: tempo total (time.perf\_counter), memória máxima, uso de CPU, tamanho em disco e, no Spark, número de tarefas e volume de shuffle (Spark UI ou event log).
3. Forçar a execução no Spark com uma ação (count(), write), já que as transformações são preguiçosas (lazy).
4. Limpar caches entre execuções quando o teste não for sobre cache, e registrar a configuração de hardware de cada teste.
5. Nos testes com Supabase e MongoDB Atlas (E9-E12), medir também a latência de rede com uma consulta trivial (SELECT 1 e o comando ping do MongoDB) e reportá-la separadamente. Para comparar só o processamento, usar o tempo do servidor (EXPLAIN ANALYZE no PostgreSQL e explain("executionStats") no MongoDB).
7. Rodar os testes nos serviços gratuitos sempre no mesmo período do dia e registrar a região escolhida para cada um. Os recursos são compartilhados e a variação entre execuções tende a ser maior.
8. Gravar todos os resultados em um único arquivo benchmarks/resultados.csv, uma linha por execução.
9. Quando uma ferramenta falhar (falta de memória, tempo limite de 30 min, cota de armazenamento excedida), registrar a falha como resultado: isso também é um achado.

## Estrutura mínima de resultados.csv:

| Experimento   | Tecnologia      | Formato   | Fração_dados   | Executores   |   Repetiçã o | Tempo_s       |
|---------------|-----------------|-----------|----------------|--------------|--------------|---------------|
| E1            | pyspark_cluster | parquet   | 0.50           | 4            |            3 | 41.8          |
| E1            | pandas          | parquet   | 0.50           | 1            |            3 | falha_memoria |
| E9            | supabase        | postgres  | recorte        | -            |            2 | 0.37          |
| E9            | mongodb_atlas   | documento | recorte        | -            |            2 | 0.52          |

Colunas adicionais recomendadas: consulta, memoria\_mb, shuffle\_mb, linhas\_resultado, latencia\_rede\_ms, tempo\_servidor\_ms, observacao. (Os valores acima são apenas ilustrativos.)

## Entregáveis finais

| Item | Conteúdo exigido |
|---|---|
| Notebook(s) | Notebook único ou sequência numerada (01_ingestao, 02_silver, 03_gold, 04_supabase_mongodb, 05_benchmarks, 06_visualizacoes) que executa do início ao fim sem erro, com markdown explicando cada passo. Incluir a Parte 1 revisada. |
| Relatório | Documento integrado das Partes 1 e 2, com no máximo 20 páginas (sem contar anexos). |
| Painel Streamlit | Link do aplicativo publicado no Streamlit Community Cloud e código em app/, com requirements.txt. |
| Apresentação | Slides para 15 minutos cobrindo as Partes 1 e 2. |
| Repositório | Código, scripts de ingestão, carga e benchmark, docker-compose.yml ou instruções do cluster, diagrama do modelo dimensional, supabase/schema.sql, supabase/consultas.sql, mongodb/pipelines.py, .env.example (sem credenciais reais), resultados.csv e README. |

## Estrutura do relatório

1. Resumo (até meia página): problema, base, arquitetura e as três principais conclusões.
2. Contexto e perguntas de pesquisa.
3. Parte 1 resumida: fonte, volume, principais problemas de qualidade, decisões de limpeza e achados da EDA.
4. Arquitetura da Parte 2: ambiente, configuração do cluster, camadas Bronze, Silver e Gold e camada de serviço.
5. Modelo dimensional: diagrama, dimensões, medidas e consultas analíticas.
6. Camada de serviço: recorte carregado e justificativa, esquema no Supabase, modelo de documentos no MongoDB Atlas, comparação relacional × documentos.
7. Resultados analíticos com visualizações e capturas de tela do painel Streamlit.
8. Testes de desempenho: plano, resultados, gráficos e interpretação de cada experimento.
9. Discussão: recomendação de qual tecnologia usar para esta base e por quê; custo × benefício do processamento distribuído, do data warehouse e de cada banco em nuvem.
10. Limitações (incluindo as dos planos gratuitos) e trabalhos futuros.
11. Referências e fontes de dados.

## Apresentação das Partes 1 e 2 (15 minutos)

Apresentação de 15 minutos. A demonstração do painel deve ser ao vivo. Como o Supabase gratuito pausa após 7 dias sem uso, acesse o painel na véspera e tenha capturas de tela como reserva.
