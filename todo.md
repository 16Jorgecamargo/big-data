# TODO

Passo a passo do que falta e do que precisa ser revisto depois de rodar o projeto do zero.

## Contexto

Os dados gerados (`data/bronze`, `data/silver`, `data/gold`) foram apagados para deixar o repositório como um clone novo. A ANEEL só publica a versão atual das bases e não guarda as anteriores. Rodar a coleta de novo baixa uma versão mais nova que a usada no relatório, gerado com o snapshot de 28/10/2026 dos pedidos e de 10/11/2026 das usinas. Por isso os números vão mudar um pouco, e tudo que está escrito à mão precisa ser conferido.

## 1. Rodar tudo do zero

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
cp .env.example .env               # porta 5433
docker compose up -d               # Postgres
.venv/bin/pytest -q                # testes (sem rede)

.venv/bin/python src/coleta.py         # ~30 min: ANEEL + IBGE + geobr -> data/bronze
.venv/bin/python src/tratamento.py     # ~11 min: silver + reports/log_limpeza.csv
.venv/bin/python -m src.gold           # ~2 min: gold + carga no schema dw
.venv/bin/jupyter nbconvert --to notebook --execute --inplace \
  --ExecutePreprocessor.timeout=3600 notebooks/projeto_final.ipynb   # ~14 min
```

São regenerados sozinhos, sem precisar editar: `reports/metadados_coleta.csv`, `reports/log_limpeza.csv`, `reports/figuras/*.png`, as saídas e os títulos dos gráficos no notebook (calculados a partir dos dados) e as tabelas no Postgres.

## 2. Números escritos à mão para atualizar

Referência da reexecução de 28/11/2026 (base da Parte 2): pedidos no mesmo snapshot de 28/10/2026 (58.229.236 linhas, 1.707.601 pedidos na silver); usinas no snapshot novo de 27/11/2026 (4.749.357 usinas, técnicas FV 4.748.453). Bronze total 67.727.046 linhas. Gold: `fato_pedidos_mensal` 228.060, `fato_usinas_mensal` 998.125, `dim_tempo` 179.

Depois do passo 1, comparar com os novos `metadados_coleta.csv`, `log_limpeza.csv` e saídas do notebook:

- [ ] `reports/relatorio.md`: volumes (linhas, MB de ZIP/CSV/Parquet, % de redução), benchmark, tabela de decisões (linhas afetadas), contagens de silver e gold, números citados nas respostas Q1 a Q5 e datas dos snapshots. Depois disso, regerar o `.docx` (seção 4).
- [ ] `reports/ficha_proposta.md`: tabela de volume e cobertura das datas.
- [ ] `reports/dicionario_dados.md`: domínios (mín./máx., contagens, % vazio) e datas de geração no cabeçalho. Os domínios vieram de um script descartável, então dá para atualizar só os números que mudarem muito.
- [ ] `README.md`: seção de números de referência (bronze 67.631.019 linhas, pedidos 58.229.236, silver 1.707.601 pedidos e 4.735.908 usinas, tamanhos) e tempos de execução.
- [ ] `docs/flows.md`: diagrama do grão (58.229.236 linhas e 1.707.601 pedidos).
- [ ] `notebooks/projeto_final.ipynb`: células markdown com números fixos (células 26, 31, 66 e 68: "1,2 mil", "0,5%", "1,7 mil", "56,5 mil", "2.769", "0,16%", "7.408", "0,43%", "76.398").
- [ ] Legendas das figuras no relatório, que repetem os títulos dos gráficos com números.

## 3. Pendências do relatório (independem dos dados)

- [ ] Capa: preencher `[disciplina]`, `[instituição]` e `[professor]`.
- [ ] Seção "Fonte e volume": uma linha dizendo que a fonte não tem DBC nem arquivo de largura fixa. Os formatos tratados são CSV com `;` em UTF-8, ZIP e o JSON da API do IBGE.
- [ ] Seção de limpeza: uma linha dizendo que não houve mudança de layout entre anos. A base é um snapshot único, com as mesmas colunas nas 5 regiões, e o `hash_colunas` é igual nos metadados.
- [ ] Q5 (perfil por região): só há o gráfico por classe. Acrescentar uma tabela pequena por região (classe, porte, modalidade, potência mediana) ou um gráfico.
- [ ] Conferir no Word se o `.docx` tem no máximo 10 páginas. A estimativa atual é de ~8.
- [ ] Citar no relatório (limitações) que reexecutar a coleta baixa a versão atual da ANEEL, e os números podem diferir.

## 4. Regerar o .docx a partir do .md

```bash
cd reports
../.venv/bin/python -c "import pypandoc; pypandoc.convert_file('relatorio.md', 'docx', outputfile='relatorio.docx', extra_args=['--resource-path=.'])"
```

Fazer isso antes de formatar no Word, porque a formatação manual se perde a cada regeração.

## 5. Ideias para a Parte 2

- [ ] Hospedar os ZIPs do snapshot (por exemplo, numa GitHub Release) e fazer o `coleta.py` baixar de lá com checksum, para os resultados serem idênticos em qualquer máquina.
- [ ] Avaliar Supabase ou MongoDB para a gold (~91 MB em CSV, cabe no plano gratuito do Supabase).
- [ ] Harmonizar os nomes das distribuidoras entre pedidos e usinas (52 contra 103 siglas, só 21 em comum).
- [ ] Opcional: o `coleta.py` apagar os CSVs extraídos depois de converter (~17 GB), mantendo só o da região Norte para o benchmark.
