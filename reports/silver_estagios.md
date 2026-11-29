# Silver na Spark UI (application_1795912775187_0001)

Job `spark/silver.py` no YARN com 4 executores (1 núcleo e 1 GB cada). Tempo total de 2.598 s, 189 estágios. Dados do History Server (`/api/v1/applications/<id>/stages`). A tabela mostra só os estágios mais pesados.

| Estágio | Tarefas | Tempo de executor | Entrada | Shuffle escrito | O que faz |
|---|---|---|---|---|---|
| 3 | 116 | 231 s | 15,4 GB | 0 | contagem dos pedidos brutos: varre os 5 CSVs de pedidos no HDFS (116 splits de ~128 MB) |
| 7 | 116 | 1.873 s | 15,4 GB | 6,5 GB | releitura dos CSVs com o `groupBy` da deduplicação (distribuidora + protocolo + foto): é o estágio mais caro do pipeline |
| 9 | 64 | 542 s | — | 5,4 GB | segundo nível da deduplicação (melhor foto por pedido), sobre o shuffle do estágio 7 |
| 12 | 64 | 210 s | — | 0 | `count()` dos 1,7 M pedidos persistidos |
| 61 | 12 | 96 s | 1,6 GB | 353 MB | leitura do CSV de usinas e deduplicação por `cod_empreendimento` |
| 104 | 5 | 421 s | — | 0 | cálculo das cercas de outlier (`percentile_approx` por classe) nas usinas |
| 120 | 8 | 751 s | — | 456 MB | join usinas × técnicas FV e gravação da silver de usinas particionada por UF |

Leitura do plano (`reports/silver_explain.txt`, agregado mensal por UF):
- `Scan parquet` com `PartitionFilters` sobre `uf`: a silver particionada já é lida por partição.
- Há dois `Exchange` antes de cada `Window`. O primeiro é o `HashAggregate` parcial e final do `GROUP BY uf, ano_mes` do Spark SQL. O segundo reparte por `uf` para a média móvel, e por `ano` no ranking.
- `SortMergeJoin` junta a média móvel e o ranking anual. Os dois lados vêm do mesmo agregado pequeno, e o AQE poderia trocar por broadcast em tempo de execução.
- O join com a população do IBGE (no pipeline de limpeza) aparece como `BroadcastHashJoin` com a dica `F.broadcast`. A opção `--no-broadcast` força `SortMergeJoin` para o experimento E5.

Gargalo: shuffle da deduplicação dos pedidos (58 M linhas brutas para 1,7 M pedidos). Gasta ~12 GB de shuffle com executores de 1 GB, e por isso o spill vai para disco.
