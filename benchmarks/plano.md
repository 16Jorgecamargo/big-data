# Plano de testes de desempenho (Parte 2, protocolo da Etapa 5)

- Todas as execuções gravam em `benchmarks/resultados.csv`, uma linha por execução: `python benchmarks/run.py E1 ... E12`.
- O resumo (mediana, desvio e execução fria por configuração) sai com `python benchmarks/run.py --summary` e vai para `benchmarks/resumo.csv`.
- O hardware fica registrado em `benchmarks/hardware.json`.

## Protocolo

- **Repetições:** 6 por configuração. A repetição 0 é a execução fria e fica fora da mediana. As repetições 1 a 5 entram na mediana e no desvio-padrão.
- **Cache:** cada repetição de Spark é um `spark-submit` novo, ou seja, sessão, executores e cache do Spark novos. O cache de páginas do SO não é limpo, porque `drop_caches` pede root no host. A anotação está em `hardware.json`. O pandas também roda em processo novo a cada repetição.
- **Ação forçada:** toda carga termina em `collect()` de um resultado pequeno, ou em escrita no preparo. Sem isso, o Spark não executaria nada.
- **Tempo:** `time.perf_counter()` medido dentro do job, da leitura até o resultado, sem contar a subida da JVM e do YARN.
- **Métricas do Spark:**
  - De onde vêm: da API REST do próprio driver, lida no fim do job.
  - `memoria_mb`: pico de heap e off-heap da JVM somado entre driver e executores.
  - `cpu_pct`: tempo de CPU dos executores ÷ tempo de parede, de modo que 400% equivale a 4 núcleos ocupados.
  - `tarefas`: tarefas concluídas.
  - `shuffle_mb`: bytes de shuffle escritos.
  - `disco_mb`: bytes lidos.
- **Métricas do pandas:** `ru_maxrss`, tempo de CPU via psutil e tamanho dos arquivos lidos. O pandas tem teto de 6 GB de memória (`RLIMIT_AS`), então estoura com `MemoryError` em vez de derrubar a máquina.
- **Falhas:** o limite é de 30 min por execução, aplicado com `timeout` dentro do container. Estouro de memória, timeout ou erro geram uma linha com `tempo_s = falha_memoria | falha_timeout | falha_erro`, e o executor continua para a próxima.
- **Recursos do cluster:**
  - Executor de benchmark: 512 MB + 384 MB de overhead e 1 núcleo, para caberem 4 executores nos 2 NodeManagers de 2560 MB.
  - AM do YARN: 256 MB.
  - `pyspark_local`: `local[4]`, com driver de 2 GB, no container `spark-client`.
- **Serviços em nuvem (E9–E11):**
  - As consultas usam os usuários só leitura (`*_RO`), que são os mesmos do painel.
  - Antes de cada consulta, um `SELECT 1` (ou `ping`) mede a latência de rede.
  - O tempo do servidor vem de `EXPLAIN (ANALYZE)` e de `explain("executionStats")`, executados logo depois da consulta.
  - `regiao` vem de `SUPABASE_REGION` e `MONGODB_REGION`, e `periodo_dia` vem do relógio local.
  - Rodar sempre no mesmo período do dia.
- **Dados das frações:**
  - O que são: cópias da Bronze de pedidos, ~58 milhões de linhas e 14,3 GB, geradas uma vez por `python benchmarks/jobs.py prepare`, com o filtro `pmod(xxhash64(NumProtocolo), 1000) < fração × 1000`.
  - Onde ficam: em `/datalake/bench`, com uma réplica.
  - Cópia local: em `data/bench/` para o pandas.
  - PII: a coluna `NumCPFCNPJ` não vai para as cópias, porque CPF e CNPJ só ficam na Bronze.

## Experimentos

| Id | Pergunta / hipótese | Variável | Fixo | Métrica | Gráfico (fase 6/7) |
|---|---|---|---|---|---|
| E1 | A partir de que tamanho o Spark ganha do pandas? Hipótese: o pandas ganha nas frações pequenas e estoura a memória perto da base inteira | tecnologia (pandas, pyspark_local, pyspark_cluster com 4 executores) × fração (0,1; 0,25; 0,5; 1,0) | leitura de CSV + `groupBy(uf, ano)` + soma da potência | tempo, memória, CPU | tempo × fração, escala log, uma linha por tecnologia |
| E2 | Quanto o formato pesa na mesma consulta? Hipótese: Parquet lê só 3 colunas e é várias vezes mais rápido | formato (CSV, CSV gzip, Parquet snappy, Parquet zstd) | E1 com fração 1,0 e 4 executores | tempo, bytes lidos | barras por formato |
| E3 | Quanto custa inferir o schema? Hipótese: a inferência lê o CSV duas vezes, então leva ~2× | schema explícito × `inferSchema` | E1 com fração 0,25 e 4 executores | tempo | barras |
| E4 | O cluster escala com os executores? Hipótese: o speedup fica abaixo do linear, porque os 8 núcleos e o disco são da mesma máquina | executores 1, 2, 4 | E1 com fração 1,0 | tempo, speedup = t(1)/t(n) | speedup × executores, com a linha ideal |
| E5 | O broadcast compensa no join com a população? Hipótese: sim, porque evita o shuffle das 4,7 milhões de usinas | broadcast × sort-merge | Silver de usinas ⋈ população IBGE (município, ano) | tempo, shuffle | barras com o shuffle anotado |
| E6 | A partição por UF ajuda no filtro `uf = 'PR'`? Hipótese: sim, porque o Spark poda as outras 26 partições | Silver particionada × cópia sem partição | filtro + agregação por classe GD | tempo, bytes lidos | barras |
| E7 | Quanto cada formato ocupa no HDFS? | CSV original, CSV reescrito, CSV gzip, Parquet snappy, Parquet zstd | pedidos completos | MB sem contar réplicas e tempo de escrita | barras de tamanho em disco por formato |
| E8 | Vale materializar a estrela na Gold? Hipótese: as consultas na Gold são bem mais rápidas que na estrela montada na hora sobre a Silver | camada: Silver (dimensões e fatos montados na hora com as mesmas funções do `spark/gold.py`) × Gold | as 10 consultas, 4 executores | tempo por consulta | barras pareadas Silver × Gold por consulta |
| E9 | Tempo das 10 consultas no Supabase | — | recorte, usuário só leitura | tempo no cliente, `EXPLAIN ANALYZE`, latência | parte do gráfico Spark SQL × Supabase × Mongo |
| E10 | Tempo das 10 pipelines no Atlas | — | recorte, usuário só leitura | tempo no cliente, `executionTimeMillis`, latência | idem |
| E11 | Latência de rede até cada serviço | `SELECT 1` × `ping`, 20 amostras por repetição | — | ms | caixa (boxplot) por serviço |
| E12 | As mesmas 10 consultas no Spark SQL sobre o recorte | — | Parquet do recorte, 4 executores | tempo por consulta | terceiro lado do gráfico E9/E10 |

Leitura de E9–E12:
- O tempo no cliente soma rede e servidor.
- Para comparar só o processamento, usa-se o tempo do servidor (E9 e E10) contra o tempo do Spark (E12), que roda local, sem rede.
- O Supabase está em us-east-2 e o Atlas em sa-east-1, então a latência de cada um aparece à parte (E11).
