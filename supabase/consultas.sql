-- As 10 consultas de warehouse/queries.sql portadas para o PostgreSQL (schema dw). Parâmetros no estilo do psycopg: %(ano_ini)s, %(ano_fim)s, %(uf)s (NULL = todos).
-- O cast explícito é porque o Postgres não descobre o tipo de um parâmetro que só aparece em "IS NULL".

-- name: q01_conexoes_mensais
-- Q1: corrida antes da Lei 14.300 — usinas conectadas por mês
SELECT t.ano_mes, MIN(t.data) >= DATE '2023-01-07' AS pos_lei_14300,
       SUM(f.qtd_usinas) AS qtd_usinas, SUM(f.potencia_kw) AS potencia_kw
FROM dw.fato_usina f
JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
WHERE t.ano BETWEEN COALESCE(%(ano_ini)s::int, 2021) AND COALESCE(%(ano_fim)s::int, 2025)
  AND (%(uf)s::text IS NULL OR m.uf = %(uf)s::text)
GROUP BY t.ano_mes
ORDER BY t.ano_mes;

-- name: q02_potencia_per_capita_uf
-- Q2: potência instalada acumulada por 100 mil habitantes, por UF, no ano final
WITH acum AS (
  SELECT m.uf, SUM(f.potencia_kw) AS potencia_kw
  FROM dw.fato_usina f
  JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
  JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
  WHERE t.ano <= COALESCE(%(ano_fim)s::int, 2025) AND m.uf NOT IN ('ignorado', 'não informado')
    AND (%(uf)s::text IS NULL OR m.uf = %(uf)s::text)
  GROUP BY m.uf
), pop AS (
  SELECT m.uf, SUM(p.populacao) AS populacao
  FROM dw.populacao_municipio_ano p
  JOIN dw.dim_municipio m ON m.sk_municipio = p.sk_municipio
  WHERE p.ano = COALESCE(%(ano_fim)s::int, 2025)
  GROUP BY m.uf
)
SELECT a.uf, a.potencia_kw, p.populacao, a.potencia_kw / p.populacao * 100000 AS kw_por_100k_hab
FROM acum a JOIN pop p ON p.uf = a.uf
ORDER BY kw_por_100k_hab DESC, a.uf;

-- name: q03_prazo_distribuidora
-- Q3: mediana de dias até a conexão e taxa de atraso por distribuidora (janela de 2022, mín. 1.000 pedidos conectados)
SELECT d.sigla, COUNT(*) AS qtd_pedidos,
       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.dias_ate_conexao) AS mediana_dias,
       AVG(CASE WHEN f.atrasado THEN 1 WHEN NOT f.atrasado THEN 0 END) AS taxa_atraso
FROM dw.fato_pedido f
JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
JOIN dw.dim_distribuidora d ON d.sk_distribuidora = f.sk_distribuidora
WHERE f.dias_ate_conexao IS NOT NULL AND f.dentro_da_janela
  AND (%(uf)s::text IS NULL OR m.uf = %(uf)s::text)
GROUP BY d.sigla
HAVING COUNT(*) >= 1000
ORDER BY mediana_dias DESC, d.sigla;

-- name: q04_motivos_regiao
-- Q4: três motivos de situação mais frequentes por região (janela de 2022)
WITH c AS (
  SELECT m.regiao, s.motivo_situacao, COUNT(*) AS qtd
  FROM dw.fato_pedido f
  JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
  JOIN dw.dim_situacao s ON s.sk_situacao = f.sk_situacao
  WHERE s.motivo_situacao <> 'não informado' AND m.regiao NOT IN ('ignorado', 'não informado')
    AND f.dentro_da_janela AND (%(uf)s::text IS NULL OR m.uf = %(uf)s::text)
  GROUP BY m.regiao, s.motivo_situacao
), r AS (
  SELECT regiao, motivo_situacao, qtd,
         qtd * 1.0E0 / SUM(qtd) OVER (PARTITION BY regiao) AS participacao,
         ROW_NUMBER() OVER (PARTITION BY regiao ORDER BY qtd DESC, motivo_situacao) AS posicao
  FROM c
)
SELECT regiao, posicao, motivo_situacao, qtd, participacao
FROM r WHERE posicao <= 3
ORDER BY regiao, posicao;

-- name: q05_perfil_classe_regiao
-- Q5: potência mediana e quantidade de usinas por classe de consumo e região
SELECT m.regiao, c.classe_consumo, COUNT(*) AS qtd_usinas,
       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.potencia_kw) AS potencia_mediana_kw
FROM dw.fato_usina f
JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
JOIN dw.dim_classe_consumo c ON c.sk_classe = f.sk_classe
WHERE f.potencia_kw IS NOT NULL AND m.regiao NOT IN ('ignorado', 'não informado')
  AND t.ano BETWEEN COALESCE(%(ano_ini)s::int, 2021) AND COALESCE(%(ano_fim)s::int, 2025)
  AND (%(uf)s::text IS NULL OR m.uf = %(uf)s::text)
GROUP BY m.regiao, c.classe_consumo
ORDER BY m.regiao, qtd_usinas DESC, c.classe_consumo;

-- name: q06_crescimento_anual_uf
-- nova: crescimento anual de potência conectada por UF (série longa)
WITH a AS (
  SELECT m.uf, t.ano, SUM(f.qtd_usinas) AS qtd_usinas, SUM(f.potencia_kw) AS potencia_kw
  FROM dw.fato_usina f
  JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
  JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
  WHERE m.uf NOT IN ('ignorado', 'não informado')
    AND t.ano BETWEEN COALESCE(%(ano_ini)s::int, 2015) AND COALESCE(%(ano_fim)s::int, 2025)
    AND (%(uf)s::text IS NULL OR m.uf = %(uf)s::text)
  GROUP BY m.uf, t.ano
)
SELECT uf, ano, qtd_usinas, potencia_kw,
       potencia_kw / LAG(potencia_kw) OVER (PARTITION BY uf ORDER BY ano) - 1 AS crescimento
FROM a
ORDER BY uf, ano;

-- name: q07_top_municipios_per_capita
-- nova: 20 municípios com mais kW por 100 mil hab. (população acima de 20 mil)
WITH acum AS (
  SELECT f.sk_municipio, SUM(f.potencia_kw) AS potencia_kw
  FROM dw.fato_usina f
  JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
  WHERE t.ano <= COALESCE(%(ano_fim)s::int, 2025)
  GROUP BY f.sk_municipio
)
SELECT m.nome, m.uf, p.populacao, a.potencia_kw, a.potencia_kw / p.populacao * 100000 AS kw_por_100k_hab
FROM acum a
JOIN dw.populacao_municipio_ano p ON p.sk_municipio = a.sk_municipio AND p.ano = COALESCE(%(ano_fim)s::int, 2025)
JOIN dw.dim_municipio m ON m.sk_municipio = a.sk_municipio
WHERE p.populacao > 20000 AND (%(uf)s::text IS NULL OR m.uf = %(uf)s::text)
ORDER BY kw_por_100k_hab DESC, m.nome, m.uf
LIMIT 20;

-- name: q08_participacao_modalidade_ano
-- nova: participação de cada modalidade nas usinas conectadas por ano
WITH c AS (
  SELECT t.ano, mo.modalidade, SUM(f.qtd_usinas) AS qtd_usinas
  FROM dw.fato_usina f
  JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
  JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
  JOIN dw.dim_modalidade mo ON mo.sk_modalidade = f.sk_modalidade
  WHERE t.ano BETWEEN COALESCE(%(ano_ini)s::int, 2015) AND COALESCE(%(ano_fim)s::int, 2025)
    AND (%(uf)s::text IS NULL OR m.uf = %(uf)s::text)
  GROUP BY t.ano, mo.modalidade
)
SELECT ano, modalidade, qtd_usinas, qtd_usinas * 1.0E0 / SUM(qtd_usinas) OVER (PARTITION BY ano) AS participacao
FROM c
ORDER BY ano, modalidade;

-- name: q09_porte_fonte_regiao
-- nova: micro × mini e fonte de geração por região
SELECT m.regiao, g.fonte_geracao, g.classe_gd, SUM(f.qtd_usinas) AS qtd_usinas, SUM(f.potencia_kw) AS potencia_kw
FROM dw.fato_usina f
JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
JOIN dw.dim_geracao g ON g.sk_geracao = f.sk_geracao
WHERE m.regiao NOT IN ('ignorado', 'não informado')
  AND t.ano BETWEEN COALESCE(%(ano_ini)s::int, 2021) AND COALESCE(%(ano_fim)s::int, 2025)
  AND (%(uf)s::text IS NULL OR m.uf = %(uf)s::text)
GROUP BY m.regiao, g.fonte_geracao, g.classe_gd
ORDER BY m.regiao, g.fonte_geracao, g.classe_gd;

-- name: q10_tipo_pessoa_uf
-- nova: participação de pessoa física × jurídica por UF
WITH c AS (
  SELECT m.uf, f.tipo_pessoa, SUM(f.qtd_usinas) AS qtd_usinas, SUM(f.potencia_kw) AS potencia_kw
  FROM dw.fato_usina f
  JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
  JOIN dw.dim_municipio m ON m.sk_municipio = f.sk_municipio
  WHERE m.uf NOT IN ('ignorado', 'não informado')
    AND t.ano BETWEEN COALESCE(%(ano_ini)s::int, 2021) AND COALESCE(%(ano_fim)s::int, 2025)
    AND (%(uf)s::text IS NULL OR m.uf = %(uf)s::text)
  GROUP BY m.uf, f.tipo_pessoa
)
SELECT uf, tipo_pessoa, qtd_usinas, potencia_kw, qtd_usinas * 1.0E0 / SUM(qtd_usinas) OVER (PARTITION BY uf) AS participacao
FROM c
ORDER BY uf, tipo_pessoa;
