-- Roda depois da carga: índice criado com a tabela cheia sai mais rápido e mais compacto.
CREATE INDEX ON dw.dim_tempo (ano);
CREATE INDEX ON dw.dim_municipio (uf);

CREATE INDEX ON dw.fato_usina (sk_tempo, sk_municipio);
CREATE INDEX ON dw.fato_usina (sk_municipio);
CREATE INDEX ON dw.fato_usina (sk_distribuidora);
CREATE INDEX ON dw.fato_usina (sk_classe);
CREATE INDEX ON dw.fato_usina (sk_geracao);
CREATE INDEX ON dw.fato_usina (sk_modalidade);

CREATE INDEX ON dw.fato_pedido (sk_tempo, sk_municipio);
CREATE INDEX ON dw.fato_pedido (sk_tempo_conexao);
CREATE INDEX ON dw.fato_pedido (sk_municipio);
CREATE INDEX ON dw.fato_pedido (sk_distribuidora);
CREATE INDEX ON dw.fato_pedido (sk_geracao);
CREATE INDEX ON dw.fato_pedido (sk_modalidade);
CREATE INDEX ON dw.fato_pedido (sk_situacao);

-- Os 3 agregados da gold, refeitos em SQL a partir das fatos (servem de conferência com a gold).
-- Sobre o recorte, então só batem com a gold nos anos que entraram no recorte.
CREATE MATERIALIZED VIEW dw.mv_usinas_mes_uf AS
SELECT t.ano_mes, m.uf, m.regiao, SUM(f.qtd_usinas) AS qtd_usinas, SUM(f.potencia_kw) AS potencia_kw
FROM dw.fato_usina f
JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
WHERE f.sk_tempo > 0
GROUP BY t.ano_mes, m.uf, m.regiao;

CREATE MATERIALIZED VIEW dw.mv_potencia_per_capita_uf_ano AS
WITH acum AS (
  SELECT y.ano, m.uf, SUM(f.potencia_kw) AS potencia_acumulada_kw
  FROM dw.fato_usina f
  JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
  JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
  JOIN generate_series(2021, 2025) AS y(ano) ON t.ano <= y.ano
  WHERE f.sk_tempo > 0
  GROUP BY y.ano, m.uf
), pop AS (
  SELECT p.ano, m.uf, SUM(p.populacao) AS populacao
  FROM dw.populacao_municipio_ano p
  JOIN dw.dim_municipio m ON m.sk_municipio = p.sk_municipio
  GROUP BY p.ano, m.uf
)
SELECT a.ano, a.uf, a.potencia_acumulada_kw, p.populacao, a.potencia_acumulada_kw / p.populacao * 100000 AS kw_por_100k_hab
FROM acum a JOIN pop p ON p.ano = a.ano AND p.uf = a.uf
WHERE a.uf NOT IN ('ignorado', 'não informado');

CREATE MATERIALIZED VIEW dw.mv_prazo_distribuidora AS
SELECT m.uf, d.sigla, SUM(f.qtd_pedidos) AS qtd_pedidos,
       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.dias_ate_conexao) AS mediana_dias,
       AVG(CASE WHEN f.atrasado THEN 1.0 WHEN NOT f.atrasado THEN 0.0 END) AS taxa_atraso
FROM dw.fato_pedido f
JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
JOIN dw.dim_distribuidora d ON d.sk_distribuidora = f.sk_distribuidora
WHERE f.dentro_da_janela
GROUP BY m.uf, d.sigla;

CREATE INDEX ON dw.mv_usinas_mes_uf (uf);
CREATE INDEX ON dw.mv_potencia_per_capita_uf_ano (ano, uf);
CREATE INDEX ON dw.mv_prazo_distribuidora (uf);
