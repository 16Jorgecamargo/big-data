# Dicionário de dados

- **Fonte:** ANEEL, Dados Abertos (CKAN `https://dadosabertos.aneel.gov.br`), pacotes
  [`atendimento-mmgd-mini-e-micro-geracao-distribuida`](https://dadosabertos.aneel.gov.br/dataset/atendimento-mmgd-mini-e-micro-geracao-distribuida) e
  [`relacao-de-empreendimentos-de-geracao-distribuida`](https://dadosabertos.aneel.gov.br/dataset/relacao-de-empreendimentos-de-geracao-distribuida);
  população do IBGE (SIDRA, `https://servicodados.ibge.gov.br/api/v3/agregados`).
- **Licença:** ODbL (Open Database License) para os conjuntos da ANEEL.
- **Data de geração dos conjuntos (`DatGeracaoConjuntoDados`, de `reports/metadados_coleta.csv`):** pedidos 2026-10-28; relação de empreendimentos 2026-11-10; informações técnicas FV 2026-10-10.
- **Data de extração (download):** 2026-11-12.
- **Descrições:** extraídas dos dicionários em PDF da ANEEL (guardados em `data/bronze/raw/docs/`). Onde o PDF e o CSV divergem, a divergência está anotada na coluna Descrição.
- **Domínios:** calculados com Spark sobre a bronze (todas as colunas são texto; datas e números foram interpretados só para estas estatísticas). Contagens de valores distintos marcadas com `~` são aproximadas (`approx_count_distinct`). "Vazio" é nulo ou só espaços. Números decimais usam vírgula na fonte e foram convertidos para ponto.
- **Dados pessoais:** `NumCPFCNPJ` e `NomTitularEmpreendimento` não têm valores exibidos.
- **Cobertura dos pedidos:** pelo PDF (Ofício Circular nº 5/2023-SFE/SRD/SMA/ANEEL), o conjunto de pedidos cobre apenas solicitações de conexão feitas entre **2022-01-07 e 2023-01-07**. Os dados observados têm datas fora dessa janela (ver `DatSolicitacao` e a partição `ano`), então a janela não vale como filtro confiável.
- **Nome silver:** nome da coluna na camada silver (fase 4). "—" indica coluna não usada na silver.

### Pedidos de conexão MMGD (`data/bronze/pedidos`)

Cobertura do PDF `dm-mmgd-mini-e-micro-geracao-distribuida.pdf` (v1.3, 26-09-2024). Linhas: 58.229.236.

| Nome original | Nome silver | Tipo (fonte) | Descrição | Domínio observado |
|---|---|---|---|---|
| `DatGeracaoConjuntoDados` | — | Data | Data do processamento da carga automática na geração do conjunto de dados abertos. | 2026-10-28 a 2026-10-28; vazio 0.00%; inválido 0; antes de 2000: 0 |
| `SigAgenteDistribuicao` | `distribuidora` | Texto (50) | Sigla da distribuidora. | 52 valores distintos (top 20 abaixo); vazio 0.00% |
| `NumCPFCNPJ` | — (vira `tipo_pessoa`) | Texto (14) | CPF/CNPJ do empreendimento de geração (a descrição do PDF diz "da distribuidora", mas o campo se comporta como o documento da fonte geradora). Na silver só sobra `PF`/`PJ`/`ignorado`. | não exibido (dado pessoal) |
| `CodMunicipioIBGE` | `cod_municipio` | Numérico (10) | Código IBGE do município onde fica o empreendimento. | ~5.196 valores distintos; vazio 0.00% |
| `NomUF` | uf (sigla via mapa de nomes) | Texto (100) | Nome da unidade da federação. | 27 valores distintos (top 20 abaixo); vazio 0.00% |
| `NomMunicipio` | `municipio` | Texto (50) | Nome do município segundo o IBGE. | ~5.381 valores distintos; vazio 0.00% |
| `DatSolicitacao` | `dat_solicitacao` | Data | Data da solicitação de cadastro. | 2015-01-19 a 2026-09-19; vazio 0.13%; inválido 0; antes de 2000: 0 |
| `DatPrzEnvio` | `dat_prazo_envio` | Data | Data do prazo de envio do cadastro (o PDF descreve como "código de envio", mas o conteúdo é data). | 2023-03-20 a 2026-10-31; vazio 0.00%; inválido 0; antes de 2000: 0 |
| `DatInj` | dat_conexao (candidato; confirmar na fase 3) | Data | Data de início para injeção. | 222-09-01 a 2099-12-31; vazio 20.38%; inválido 0; antes de 2000: 2 |
| `DatLim` | `dat_limite` | Data | Data limite para injeção (art. 655-O, §4º, REN 1/2021). | 1900-03-31 a 2053-02-14; vazio 31.81%; inválido 0; antes de 2000: 9822 |
| `DatOrcamentoConexao` | `dat_orcamento` | Data | Data do orçamento da conexão. | 2018-09-11 a 2032-06-23; vazio 8.44%; inválido 0; antes de 2000: 0 |
| `DatVistoria` | `dat_vistoria` | Data | Data da realização da vistoria. | 222-09-01 a 9999-12-31; vazio 20.47%; inválido 0; antes de 2000: 2 |
| `DscFonteGeracao` | `fonte_geracao` | Texto | Fonte/tipo de geração do empreendimento. O PDF lista `SigTipoGeracao` (UFV, EOL, UTE...), mas o CSV traz `DscFonteGeracao`. | `UFV` (58.138.598); `CGH` (51.286); `(vazio)` (12.713); `UTE` (10.828); `EOL` (8.404); `OUTROS` (7.407) |
| `DscModalidade` | `modalidade` | Texto (30) | Descrição da modalidade de geração. | `GERACAO LOCAL` (38.401.680); `AUTOCONSUMO REMOTO` (17.910.060); `GERACAO COMPARTILHADA` (1.497.862); `EMUCs` (252.191); `(vazio)` (167.443) |
| `DscMotivoSituacao` | `motivo_situacao` | Texto (110) | Motivo de não aceitação na análise da documentação. | 20 valores distintos (lista abaixo); vazio 82.89% |
| `DscNecessidadeObras` | `necessidade_obras` | Texto (30) | Indicação de necessidade de obras. | `NAO` (50.194.162); `SIM` (4.648.770); `(vazio)` (3.386.304) |
| `DscSituacaoConexao` | `situacao` | Texto (50) | Situação da conexão. | 19 valores distintos (lista abaixo); vazio 0.00% |
| `DscStatusConexao` | `status` | Texto (100) | Situação do pedido de conexão. | `Pedidos Conectados` (45.680.780); `Pedidos Negados` (9.104.931); `Pedidos em Estoque` (3.443.525) |
| `DscSubgrupoTarifario` | `subgrupo_tarifario` | Texto (10) | Subgrupo tarifário da unidade (o PDF lista A1, A2, A3, A3a, A4, A5 subterrâneo, B1 a B4). | 12 valores distintos (lista abaixo); vazio 0.24% |
| `MdaPotencia` | `potencia_kw` | Numérico (12,2) | Potência da central de micro ou minigeração (kW; decimal com vírgula). | mín 0, máx ≈ 8.605.290 (6 algarismos significativos); vazio 0.04%; inválido 0; ≤ 0: 211610 |
| `NumProtocolo` | `num_protocolo` | Texto (30) | Número do protocolo do pedido. | ~1.621.909 valores distintos; vazio 0.00% |
| `ano` | ano (partição) | Texto (derivada) | Partição da bronze: ano de `DatSolicitacao`; `desconhecido` quando inválido. | 13 valores distintos (lista abaixo); vazio 0.00% |
| `uf` | uf (partição) | Texto (derivada) | Partição da bronze: sigla da UF derivada de `NomUF`. | 27 valores distintos (top 20 abaixo); vazio 0.00% |

Valores observados (colunas com mais de 6 valores):

- `SigAgenteDistribuicao` (52 valores, vazio 0.00%): `Cemig-D` (8.088.245); `RGE` (5.105.081); `Neoenergia Coelba` (4.524.475); `Copel-Dis` (4.260.009); `CPFL Paulista` (3.808.782); `Celesc-Dis` (2.445.740); `Enel GO` (2.350.758); `Energisa MT` (2.254.923); `Neoenergia Pernambuco` (2.212.716); `Neoenergia Elektro` (1.819.541); `Equatorial PA` (1.682.315); `Enel CE` (1.625.758); `Energisa MS` (1.463.036); `Enel RJ` (1.391.753); `Neoenergia Cosern` (1.375.049); `EDP ES` (1.293.448); `CEEE Equatorial` (1.123.456); `Equatorial MA` (1.023.958); `Equatorial PI` (983.229); `Energisa Sul-Sudeste` (890.234)
- `NomUF` (27 valores, vazio 0.00%): `SAO PAULO` (8.757.118); `MINAS GERAIS` (8.563.678); `RIO GRANDE DO SUL` (6.449.029); `BAHIA` (4.530.917); `PARANA` (4.330.077); `SANTA CATARINA` (2.465.464); `GOIAS` (2.375.143); `RIO DE JANEIRO` (2.260.324); `PERNAMBUCO` (2.210.584); `MATO GROSSO` (2.102.936); `PARA` (1.692.793); `CEARA` (1.636.517); `MATO GROSSO DO SUL` (1.560.606); `ESPIRITO SANTO` (1.485.866); `RIO GRANDE DO NORTE` (1.386.509); `PIAUI` (1.092.154); `MARANHAO` (1.023.958); `TOCANTINS` (783.528); `ALAGOAS` (729.420); `PARAIBA` (676.217)
- `DscMotivoSituacao` (20 valores, vazio 82.89%): `(vazio)` (48.266.771); `Documentação incorreta` (3.596.751); `Outras não conformidades` (2.385.175); `Documentação incompleta` (1.253.789); `Não  apresentação  das  informações  ou  não  execução  das  obras  pelo acessante (art. 89, I)` (778.290); `Não devolução dos contratos assinados no prazo (art. 83, § 7º, III)` (461.456); `Perda de validade: outros motivos;Caso o Orçamento tenha sido cancelado` (396.826); `Desistência do consumidor e demais usuários (art. 83, § 7º, V)` (388.400); `Não aprovação nos prazos estabelecidos (art. 83, § 7º, I)` (350.777); `Cancelamento: outros motivos` (205.409); `Identificada a Divisão` (78.116); `Identificação de divisão` (16.878); `Não pagamento da participação financeira nas condições estabelecidas pela distribuidora (art. 83, § 7º, II)` (16.745); `Suspensão: outros motivos` (14.280); `Não obtenção de servidão de passagem ou via de acesso (art. 89, II)` (8.943); `Não   obtenção   de   licença,   autorização   ou   aprovação   de   autoridade competente (art. 89, II)` (6.610); `Casos fortuitos ou de força maior (art. 89, V)` (2.324); `Aplicação das vedações definidas no art. 655-D da REN 1.000/2021` (849); `Não pagamento dos custos de adequação no sistema de medição (art. 83, § 7º, IV)` (812); `Transferência  de  controle  societário  antes  da  aprovação ou  solicitação  da vistoria (art. 83, § 7º, VI)` (35)
- `DscSituacaoConexao` (19 valores, vazio 0.00%): `Enquadrado como GD I` (43.661.262); `Solicitação de orçamento indeferida (art. 71, II)` (7.254.681); `Enquadramento como GD II` (2.017.580); `Vistoria não solicitada` (1.963.190); `Orçamento Perdeu Validade` (1.208.220); `Orçamento Cancelado` (635.706); `Vistoria reprovada, aguardando nova solicitação` (429.799); `Aguardando injeção de energia` (419.055); `Outros` (148.986); `Obra em execução pela distribuidora` (122.009); `Estudos, projetos e orçamento em elaboração` (95.957); `Obra em execução pelo consumidor(antecipação)` (76.168); `Aguardando Aprovação do Orçamento` (75.837); `outros (obra em comissionamento, etc) ` (52.039); `Prazo de Obra Suspenso` (48.657); `Aguardando Assinatura do Contrato` (8.036); `Não enquadrado no SCEE` (6.324); `Distribuidora em fase de emissão do contrato` (3.792); `Enquadrado como GD III` (1.938)
- `DscSubgrupoTarifario` (12 valores, vazio 0.24%): `B1` (42.022.898); `B3` (7.421.666); `B2` (5.953.871); `A4` (1.802.076); `A0` (635.296); `A3a` (147.763); `(vazio)` (141.013); `A3` (79.641); `B4a` (8.624); `A4a` (7.806); `A1` (7.660); `AS` (922)
- `ano` (13 valores, vazio 0.00%): `2022` (52.370.524); `2023` (5.158.902); `2024` (347.451); `2021` (140.539); `desconhecido` (75.417); `2020` (69.763); `2019` (37.154); `2025` (26.056); `2018` (2.331); `2026` (1.059); `2015` (20); `2017` (15); `2016` (5)
- `uf` (27 valores, vazio 0.00%): `SP` (8.757.118); `MG` (8.563.678); `RS` (6.449.029); `BA` (4.530.917); `PR` (4.330.077); `SC` (2.465.464); `GO` (2.375.143); `RJ` (2.260.324); `PE` (2.210.584); `MT` (2.102.936); `PA` (1.692.793); `CE` (1.636.517); `MS` (1.560.606); `ES` (1.485.866); `RN` (1.386.509); `PI` (1.092.154); `MA` (1.023.958); `TO` (783.528); `AL` (729.420); `PB` (676.217)

### Relação de empreendimentos de GD (`data/bronze/usinas`)

Cobertura do PDF `dm-geracao-distribuida-relacao-de-empreendimentos.pdf` (v2.3, 17-11-2025). Linhas: 4.735.908.

| Nome original | Nome silver | Tipo (fonte) | Descrição | Domínio observado |
|---|---|---|---|---|
| `DatGeracaoConjuntoDados` | — | Data | Data do processamento da carga automática na geração do conjunto. | 2026-11-10 a 2026-11-10; vazio 0.00%; inválido 0; antes de 2000: 0 |
| `AnmPeriodoReferencia` | — | Texto (7) | Ano e mês de referência dos dados. | `11/2026` (4.735.908) |
| `NumCNPJDistribuidora` | — | Texto (14) | CNPJ da distribuidora. | ~99 valores distintos; vazio 0.00% |
| `SigAgente` | `distribuidora` | Texto (20) | Sigla da distribuidora. | 103 valores distintos (top 20 abaixo); vazio 0.01% |
| `NomAgente` | — | Texto (200) | Nome da distribuidora. | ~100 valores distintos; vazio 0.00% |
| `CodClasseConsumo` | — | Texto (5) | Código da classe de consumo (tipo alterado após o novo sistema). | 11 valores distintos (lista abaixo); vazio 0.00% |
| `DscClasseConsumo` | `classe_consumo` | Texto (20) | Descrição da classe de consumo da unidade consumidora. | 10 valores distintos (lista abaixo); vazio 0.00% |
| `CodSubGrupoTarifario` | — | Texto | Código do subgrupo tarifário. Segundo o PDF, não existe mais no sistema novo. | `(vazio)` (4.735.908) |
| `DscSubGrupoTarifario` | `subgrupo_tarifario` | Texto (10) | Subgrupo tarifário (A1 a A4, AS, B1 a B4). | 11 valores distintos (lista abaixo); vazio 0.00% |
| `CodUFibge` | — (usado para `regiao`) | Texto (2) | Código IBGE da UF; o primeiro dígito define a região (`REGIAO_BY_UF_CODE`). | 27 valores distintos (top 20 abaixo); vazio 0.00% |
| `SigUF` | `uf` | Texto (2) | Sigla da UF. | 27 valores distintos (top 20 abaixo); vazio 0.00% |
| `CodRegiao` | — | Texto (4) | Código da região. O PDF diz "mesorregião"; no CSV é 1 a 5 e não bate com o código IBGE das grandes regiões (5 = Sudeste). | `5` (1.600.708); `3` (1.126.261); `4` (969.096); `1` (673.681); `2` (366.162) |
| `NomRegiao` | — (a `regiao` da silver vem de `CodUFibge`) | Texto (50) | Nome da região. O PDF diz "mesorregião", mas os valores são as 5 grandes regiões. | `Sudeste` (1.600.708); `Nordeste` (1.126.261); `Sul` (969.096); `Centro Oeste` (673.681); `Norte` (366.162) |
| `CodMunicipioIbge` | `cod_municipio` | Texto | Código IBGE do município da unidade. | ~5.306 valores distintos; vazio 0.00% |
| `NomMunicipio` | `municipio` | Texto (40) | Nome do município segundo o IBGE. | ~5.456 valores distintos; vazio 0.00% |
| `CodCEP` | — | Texto (10) | CEP da região da unidade. | ~134.378 valores distintos; vazio 0.04% |
| `SigTipoConsumidor` | — (`tipo_pessoa` vem do CPF/CNPJ) | Texto (2) | `PF` ou `PJ`. | `PF` (4.362.589); `PJ` (371.211); `(vazio)` (2.108) |
| `NumCPFCNPJ` | — (vira `tipo_pessoa`) | Texto (14) | CPF/CNPJ do titular (tarjado). | não exibido (dado pessoal) |
| `CodEmpreendimento` | `cod_empreendimento` | Texto (21) | Código do empreendimento de GD; chave com `CodGeracaoDistribuida` das técnicas FV. | ~4.692.165 valores distintos; vazio 0.00% |
| `DthAtualizaCadastralEmpreend` | — | Data/hora | Data da última atualização cadastral. Segundo o PDF, não existe mais no sistema novo. | 1900-01-01 a 2026-10-05; vazio 0.00%; inválido 0; antes de 2000: 69 |
| `SigModalidadeEmpreendimento` | — | Texto (1) | Sigla da modalidade: P (micro/minigeração), R (autoconsumo remoto), C (geração compartilhada), M (múltiplas UC). | `(vazio)` (4.735.908) |
| `DscModalidadeHabilitado` | `modalidade` | Texto (50) | Descrição da modalidade habilitada. | `Geracao na propria UC` (3.407.163); `Auto consumo remoto` (1.299.114); `Compartilhada` (22.877); `Condomínio` (6.396); `(vazio)` (358) |
| `QtdUCRecebeCredito` | `qtd_uc_credito` | Numérico (16,2) | Quantidade de UCs beneficiárias dos excedentes. | mín 1, máx 24950; vazio 0.00%; inválido 0; ≤ 0: 0 |
| `SigTipoGeracao` | — | Texto (10) | Tipo de geração: UTN, UTE, UHE, UFV, PCH, EOL, CGU, CGH. | `UFV` (4.735.003); `UTE` (583); `(vazio)` (156); `EOL` (85); `CGH` (81) |
| `DscFonteGeracao` | `fonte_geracao` | Texto (50) | Fonte/combustível do empreendimento. | 18 valores distintos (lista abaixo); vazio 0.00% |
| `DscPorte` | `porte` | Texto (12) | Porte: microgeração ou minigeração. | `Microgeracao` (4.714.143); `Minigeracao` (21.765) |
| `MdaPotenciaInstaladaKW` | `potencia_kw` | Medida (6,2) | Potência instalada em kW (soma das potências ativas nominais; decimal com vírgula). | mín 0, máx 5000; vazio 0.00%; inválido 0; ≤ 0: 6 |
| `NomSubEstacao` | — | Texto (50) | Subestação vinculada ao empreendimento. | ~351 valores distintos; vazio 99.94% |
| `NumCoordESub` | — | Numérico (20,1) | Coordenada da subestação. O PDF descreve `NumCoordESub` como latitude, mas os valores (-65 a -37) são longitudes. | mín -65.34, máx -37.79; vazio 99.94%; inválido 0; ≤ 0: 2908 |
| `NumCoordNSub` | — | Numérico (20,1) | Coordenada da subestação. O PDF descreve `NumCoordNSub` como longitude, mas os valores (-30 a 3) são latitudes. | mín -30.09, máx 3.2; vazio 99.94%; inválido 0; ≤ 0: 2681 |
| `NomTitularEmpreendimento` | — (nunca sai da bronze) | Texto | Nome do titular (tarjado). | não exibido (dado pessoal) |
| `uf` | uf (partição) | Texto (derivada) | Partição da bronze, igual a `SigUF`; `desconhecido` quando vazio. | 27 valores distintos (top 20 abaixo); vazio 0.00% |

Valores observados (colunas com mais de 6 valores):

- `SigAgente` (103 valores, vazio 0.01%): `CEMIG-D` (426.729); `COELBA` (337.314); `COPEL-DIS` (329.727); `CPFL-PAULISTA` (329.275); `RGE SUL` (315.642); `EMT` (242.573); `EQUATORIAL GO` (210.852); `ELEKTRO` (183.993); `CELESC` (180.852); `Neoenergia PE` (180.452); `EMS` (170.422); `EQUATORIAL PA` (162.114); `ENEL CE` (152.766); `ENEL RJ` (132.484); `COSERN` (124.120); `EQUATORIAL MA` (98.972); `EDP ES` (98.413); `EQUATORIAL PI` (91.585); `ESS` (85.771); `CEEE-D` (72.572)
- `CodClasseConsumo` (11 valores, vazio 0.00%): `RE` (3.791.398); `CO` (424.808); `RU` (398.532); `IN` (57.585); `REBR` (49.747); `PP` (13.160); `SP` (393); `IP` (234); `CPR` (49); `RE ` (1); `REBR ` (1)
- `DscClasseConsumo` (10 valores, vazio 0.00%): `Residencial` (3.791.399); `Comercial` (424.808); `Rural` (398.532); `Industrial` (57.585); `REBR` (49.747); `Poder Público` (13.160); `Serviço Público` (393); `Iluminação pública` (234); `Consumo Próprio` (49); `REBR ` (1)
- `DscSubGrupoTarifario` (11 valores, vazio 0.00%): `B1` (3.828.728); `B3` (460.653); `B2` (400.038); `A4` (36.678); `AS` (3.854); `A3A` (2.220); `A3a` (1.181); `A1` (1.034); `A3` (909); `B4` (442); `A2` (171)
- `CodUFibge` (27 valores, vazio 0.00%): `35` (795.781); `31` (484.841); `43` (433.022); `29` (337.527); `41` (335.905); `51` (242.600); `52` (214.651); `33` (208.061); `42` (200.169); `50` (180.435); `26` (179.587); `15` (162.464); `23` (152.678); `24` (124.087); `32` (112.025); `21` (99.165); `22` (90.520); `17` (68.878); `11` (66.762); `25` (57.567)
- `SigUF` (27 valores, vazio 0.00%): `SP` (795.781); `MG` (484.841); `RS` (433.022); `BA` (337.527); `PR` (335.905); `MT` (242.600); `GO` (214.651); `RJ` (208.061); `SC` (200.169); `MS` (180.435); `PE` (179.587); `PA` (162.464); `CE` (152.678); `RN` (124.087); `ES` (112.025); `MA` (99.165); `PI` (90.520); `TO` (68.878); `RO` (66.762); `PB` (57.567)
- `DscFonteGeracao` (18 valores, vazio 0.00%): `Radiação solar` (4.735.003); `Biogás - RA` (360); `(vazio)` (156); `Biogás - RU` (96); `Potencial hidráulico` (92); `Cinética do vento` (85); `Biogás-AGR` (46); `Biogás - Floresta` (20); `Bagaço de Cana de Açúcar` (19); `Gás de Alto Forno - Biomassa` (7); `Casca de Arroz` (6); `Gás Natural` (6); `Resíduos Sólidos Urbanos - RU` (4); `Resíduos Florestais` (3); `Lenha` (2); `Etanol` (1); `Óleos vegetais` (1); `Óleo Diesel` (1)
- `uf` (27 valores, vazio 0.00%): `SP` (795.781); `MG` (484.841); `RS` (433.022); `BA` (337.527); `PR` (335.905); `MT` (242.600); `GO` (214.651); `RJ` (208.061); `SC` (200.169); `MS` (180.435); `PE` (179.587); `PA` (162.464); `CE` (152.678); `RN` (124.087); `ES` (112.025); `MA` (99.165); `PI` (90.520); `TO` (68.878); `RO` (66.762); `PB` (57.567)

### Informações técnicas FV (`data/bronze/usinas_tecnicas_fv`)

Cobertura do PDF `dm-empreendimentos-geracao-distribuida-fotovoltaica-informacoes-tecnicas.pdf` (v1.0, 23-08-2023). Linhas: 4.665.875.

| Nome original | Nome silver | Tipo (fonte) | Descrição | Domínio observado |
|---|---|---|---|---|
| `DatGeracaoConjuntoDados` | — | Data | Data do processamento da carga automática. | 2026-10-10 a 2026-10-10; vazio 0.00%; inválido 1; antes de 2000: 0 |
| `CodGeracaoDistribuida` | — (chave do join com `cod_empreendimento`) | Texto (21) | Código da unidade geradora. | ~4.608.233 valores distintos; vazio 0.00% |
| `MdaAreaArranjo` | `area_arranjo_m2` | Numérico (8,2) | Área total do arranjo fotovoltaico (m²; unidade inferida, o PDF não informa). | mín 0, máx 977177; vazio 0.00%; inválido 0; ≤ 0: 155 |
| `MdaPotenciaInstalada` | — | Numérico (6,2) | Potência instalada (a `potencia_kw` da silver vem da relação de empreendimentos). | mín 0, máx 5000; vazio 0.00%; inválido 0; ≤ 0: 6 |
| `NomFabricanteModulo` | `fabricante_modulo` | Texto (100) | Fabricante do módulo. | ~50.698 valores distintos; vazio 2.58% |
| `NomFabricanteInversor` | `fabricante_inversor` | Texto (100) | Fabricante do inversor. | ~37.671 valores distintos; vazio 1.40% |
| `DatConexao` | `dat_conexao` | Data | Data da conexão da unidade geradora. | 1900-01-01 a 2026-08-31; vazio 0.00%; inválido 180; antes de 2000: 56 |
| `MdaPotenciaModulos` | — | Numérico (6,2) | Soma das potências nominais dos módulos. O PDF diz "MW (quilowatt)", unidade ambígua; os valores (máx 9996) sugerem kW. | mín 0, máx 9996; vazio 0.00%; inválido 0; ≤ 0: 102 |
| `MdaPotenciaInversores` | — | Numérico (6,2) | Soma das potências nominais dos inversores. O PDF diz "MW (quilowatt)", unidade ambígua; os valores (máx 9920) sugerem kW. | mín 0, máx 9920; vazio 0.00%; inválido 0; ≤ 0: 90 |
| `QtdModulos` | `qtd_modulos` | Numérico (10) | Quantidade de módulos. | mín 0, máx ≈ 1.016.660.000 (6 algarismos significativos); vazio 0.00%; inválido 180; ≤ 0: 113 |
| `NomModeloModulo` | — | Texto (100) | Modelo do módulo. | ~382.626 valores distintos; vazio 0.82% |
| `NomModeloInversor` | — | Texto (100) | Modelo do inversor. | ~311.394 valores distintos; vazio 0.81% |

### População por município e ano (`data/bronze/ibge/populacao_municipio_ano.parquet`)

Fonte: IBGE SIDRA, tabela 6579 (estimativas) e 4709 (Censo 2022); anos faltantes interpolados em `coleta.py`. Linhas: 27.855.

| Nome original | Nome silver | Tipo (fonte) | Descrição | Domínio observado |
|---|---|---|---|---|
| `cod_municipio` | `cod_municipio` | Texto (7) | Código IBGE do município, 7 dígitos (chave de junção). | 5571 municípios |
| `ano` | — (usado só na junção com `ano_mes`) | Inteiro | Ano da população. | 2021 a 2025 |
| `populacao` | `populacao` | Inteiro | População residente do município no ano. | mín 771, máx 12396372 |
| `fonte` | — | Texto | Origem do valor. | `censo` (5570); `interpolado` (5574); `estimativa` (16711) |

## Observações sobre qualidade (achados da bronze)

- Datas absurdas: `DatInj` e `DatVistoria` têm ano 222 e até 9999; `DatLim` tem 9.822 linhas antes de 2000 (mínimo 1900-03-31); `DatConexao` das técnicas FV tem 56 antes de 2000 e 180 linhas não interpretáveis como data.
- Essas 180 linhas das técnicas FV também têm `QtdModulos` não numérico (provável deslocamento de colunas), e `QtdModulos` chega a ~1,0e9.
- `MdaPotencia` dos pedidos tem 211.610 linhas com valor ≤ 0 e máximo de ~8,6e6 kW (outlier).
- `CodSubGrupoTarifario` e `SigModalidadeEmpreendimento` vêm 100% vazios na relação de empreendimentos; `AnmPeriodoReferencia` é sempre `11/2026`.
- `DscSubgrupoTarifario` dos pedidos tem `AS`, `A0`, `B4a` e `A4a`, fora da lista do PDF (que traz A5 para subterrâneo); na relação há `A3A` e `A3a` (caixa diferente) para o mesmo subgrupo.
- Valores com espaços sobrando e variações de caixa (`RE `, `REBR `, `Não  apresentação`) exigem trim e padronização na silver.
- A tabela de população tem 5.571 municípios; `fonte = interpolado` marca anos preenchidos por interpolação em `coleta.py`.
- O PDF da relação de empreendimentos lista `NumCoordNEmpreendimento` e `NumCoordEEmpreendimento` (coordenadas do empreendimento), mas essas colunas não existem no CSV.
