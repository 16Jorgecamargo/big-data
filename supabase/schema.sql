-- Esquema estrela da gold no Supabase (schema dw). A carga derruba e recria tudo, então rodar de novo é seguro.
DROP SCHEMA IF EXISTS dw CASCADE;
CREATE SCHEMA dw;

CREATE TABLE dw.dim_tempo (
  sk_tempo integer PRIMARY KEY,
  data date,
  ano smallint,
  mes smallint,
  trimestre smallint,
  nome_mes text NOT NULL,
  ano_mes text NOT NULL,
  pos_lei_14300 boolean
);

CREATE TABLE dw.dim_municipio (
  sk_municipio integer PRIMARY KEY,
  cod_ibge text NOT NULL UNIQUE,
  nome text NOT NULL,
  uf text NOT NULL,
  regiao text NOT NULL,
  lat double precision,
  lon double precision
);

CREATE TABLE dw.dim_distribuidora (
  sk_distribuidora smallint PRIMARY KEY,
  sigla text NOT NULL UNIQUE
);

CREATE TABLE dw.dim_classe_consumo (
  sk_classe smallint PRIMARY KEY,
  classe_consumo text NOT NULL,
  subgrupo_tarifario text NOT NULL
);

CREATE TABLE dw.dim_geracao (
  sk_geracao smallint PRIMARY KEY,
  fonte_geracao text NOT NULL,
  porte text NOT NULL,
  classe_gd text NOT NULL
);

CREATE TABLE dw.dim_modalidade (
  sk_modalidade smallint PRIMARY KEY,
  modalidade text NOT NULL UNIQUE
);

CREATE TABLE dw.dim_situacao (
  sk_situacao smallint PRIMARY KEY,
  situacao text NOT NULL,
  status text NOT NULL,
  motivo_situacao text NOT NULL,
  necessidade_obras text NOT NULL
);

CREATE TABLE dw.populacao_municipio_ano (
  sk_municipio integer NOT NULL REFERENCES dw.dim_municipio,
  ano smallint NOT NULL,
  populacao integer NOT NULL,
  PRIMARY KEY (sk_municipio, ano)
);

-- colunas fixas primeiro e texto no fim: menos padding por linha
CREATE TABLE dw.fato_usina (
  sk_tempo integer NOT NULL REFERENCES dw.dim_tempo,
  sk_municipio integer NOT NULL REFERENCES dw.dim_municipio,
  sk_distribuidora smallint NOT NULL REFERENCES dw.dim_distribuidora,
  sk_classe smallint NOT NULL REFERENCES dw.dim_classe_consumo,
  sk_geracao smallint NOT NULL REFERENCES dw.dim_geracao,
  sk_modalidade smallint NOT NULL REFERENCES dw.dim_modalidade,
  qtd_uc_recebe_credito integer,
  qtd_usinas smallint NOT NULL,
  potencia_kw numeric(12, 3),
  tipo_pessoa text NOT NULL,
  id_usina text PRIMARY KEY
);

CREATE TABLE dw.fato_pedido (
  sk_tempo integer NOT NULL REFERENCES dw.dim_tempo,
  sk_tempo_conexao integer NOT NULL REFERENCES dw.dim_tempo,
  sk_municipio integer NOT NULL REFERENCES dw.dim_municipio,
  sk_distribuidora smallint NOT NULL REFERENCES dw.dim_distribuidora,
  sk_geracao smallint NOT NULL REFERENCES dw.dim_geracao,
  sk_modalidade smallint NOT NULL REFERENCES dw.dim_modalidade,
  sk_situacao smallint NOT NULL REFERENCES dw.dim_situacao,
  dias_ate_conexao integer,
  qtd_pedidos smallint NOT NULL,
  atrasado boolean,
  dentro_da_janela boolean NOT NULL,
  potencia_kw numeric(12, 3),
  id_pedido text PRIMARY KEY
);

-- agregados da gold completos (sem recorte): os totais nacionais do painel saem daqui, iguais aos do Mongo
CREATE TABLE dw.agg_usinas_mes_uf (
  ano_mes text NOT NULL,
  uf text NOT NULL,
  regiao text NOT NULL,
  qtd_usinas integer NOT NULL,
  potencia_kw double precision,
  PRIMARY KEY (uf, ano_mes)
);

CREATE TABLE dw.agg_potencia_per_capita_uf_ano (
  ano smallint NOT NULL,
  uf text NOT NULL,
  potencia_acumulada_kw double precision,
  populacao integer NOT NULL,
  kw_por_100k_hab double precision,
  PRIMARY KEY (ano, uf)
);

CREATE TABLE dw.agg_prazo_distribuidora (
  uf text NOT NULL,
  sigla text NOT NULL,
  qtd_pedidos integer NOT NULL,
  mediana_dias double precision,
  taxa_atraso double precision,
  PRIMARY KEY (uf, sigla)
);
