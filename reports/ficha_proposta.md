# Ficha de proposta: geração distribuída solar no Brasil

## Tema

A geração distribuída solar explodiu no Brasil nos últimos anos. As distribuidoras de energia acompanharam esse crescimento? Este projeto cruza duas frentes:

- **Demanda e desempenho das distribuidoras:** pedidos de conexão (MMGD), prazos entre solicitação e conexão, situação e motivos de rejeição ou pendência.
- **Resultado instalado:** usinas de geração distribuída já registradas, potência instalada e perfil (classe de consumo, porte, fonte, modalidade).

## Fontes

| Fonte | Conjunto | Conteúdo | Licença |
|---|---|---|---|
| ANEEL | [atendimento-mmgd-mini-e-micro-geracao-distribuida](https://dadosabertos.aneel.gov.br/dataset/atendimento-mmgd-mini-e-micro-geracao-distribuida) | Pedidos de conexão de micro e minigeração, por região (CSV em ZIP e Parquet) | ODbL |
| ANEEL | [relacao-de-empreendimentos-de-geracao-distribuida](https://dadosabertos.aneel.gov.br/dataset/relacao-de-empreendimentos-de-geracao-distribuida) | Usinas registradas e suas informações técnicas fotovoltaicas | ODbL |
| IBGE | SIDRA (população por município e ano) e `geobr` (malhas municipais e estaduais) | Segunda fonte: taxas por habitante e mapas | A confirmar na coleta |

A ANEEL disponibiliza um dicionário de dados em PDF para cada conjunto. Ele será a referência para a documentação das variáveis.

A coleta baixa os arquivos ZIP/CSV, e não os Parquet prontos. Assim, o projeto trata o separador `;`, a codificação (UTF-8, verificada na coleta) e a estrutura dos ZIPs, e a comparação CSV × Parquet da Etapa 1 usa dados de fato convertidos por nós.

**Chave de integração:** código IBGE do município, com 7 dígitos, em todas as bases.

## Recorte

- **UFs:** as 27 unidades federativas.
- **Período:** de janeiro de 2021 até o último mês completo disponível. *Cobertura observada na coleta (snapshot de 28/10/2026):* datas de solicitação de 19/01/2015 a 19/09/2026, mas só 0,6% das linhas ficam fora de 2022 a 2024 e os meses de 2026 têm poucos registros. Recorte proposto: janeiro de 2021 a dezembro de 2025 (60 meses), tratando 2026 como parcial. O recorte cobre antes e depois da Lei 14.300/2022, cujas novas regras de compensação passam a valer em 2023. O recorte deve cobrir pelo menos 36 meses.

## Volume estimado

| Base | Linhas | Observação |
|---|---|---|
| Pedidos de conexão (MMGD) | 58.229.236 | 5 arquivos regionais, 21 colunas (CSV de 28/10/2026; os Parquet prontos da ANEEL, que não usamos, informam 35.809.984 linhas, divergência ainda sem explicação fechada) |
| Usinas de geração distribuída | 4.735.908 | 31 colunas |
| Informações técnicas fotovoltaicas | 4.665.875 | 12 colunas |

O requisito de pelo menos 5 milhões de linhas é atendido só pelos pedidos de conexão. Volumes são contagens informadas pela ANEEL (CKAN, 2026-11-12), a confirmar na coleta.

## Perguntas de pesquisa

1. Como evoluíram, mês a mês, os pedidos de conexão e a potência conectada? Houve uma corrida antes da Lei 14.300 e uma queda depois?
2. Quais UFs e municípios têm mais potência solar instalada por 100 mil habitantes?
3. Quais distribuidoras levam mais tempo entre o pedido e a conexão, e quantas perdem o prazo legal?
4. Quais são os principais motivos de rejeição ou pendência, e eles mudam entre as regiões?
5. Qual é o perfil do que é instalado (classe de consumo, porte, modalidade local ou remota, potência típica) em cada região?

## Tratamento de dados pessoais

Os conjuntos trazem campos pessoais, como CPF/CNPJ e nome do titular. Eles serão removidos ou reduzidos a PF/PJ na camada silver; nenhum dado pessoal vai para a gold nem para os relatórios. A bronze é local e fica fora do repositório.

## Próximos passos

1. Coleta automatizada com verificação de arquivos já baixados e repetição em caso de falha.
2. Checagem de cobertura temporal, da granularidade dos pedidos (`NumProtocolo` repetido) e do significado dos campos de data.
3. Definição do período final e da granularidade da camada gold após a inspeção dos dados.
