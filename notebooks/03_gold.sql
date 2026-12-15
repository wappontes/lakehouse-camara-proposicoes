-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 - Gold: respostas de negócio sobre as proposições
-- MAGIC
-- MAGIC Duas tabelas, cada uma com uma pergunta:
-- MAGIC 1. `proposicoes_por_tipo_mes`: **quais tipos de proposição dominam a pauta em cada mês?**
-- MAGIC 2. `proposicoes_por_dia`: **em que dias a Câmara recebe mais proposições?**
-- MAGIC
-- MAGIC Só SQL. Fonte: `camara.silver.proposicoes`, linhas com `apresentado_em` preenchido.
-- MAGIC A última célula **falha o Job** se alguma Gold não somar o mesmo que a Silver.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS camara.gold;

-- COMMAND ----------

CREATE OR REPLACE TABLE camara.gold.proposicoes_por_tipo_mes
COMMENT 'Proposições apresentadas por mês e tipo (sigla). pct_do_mes soma 100 em cada mês. Fonte: camara.silver.proposicoes, com apresentado_em preenchido'
AS
SELECT
  date_format(apresentado_em, 'yyyy-MM') AS mes,
  sigla_tipo,
  count(*) AS proposicoes,
  round(100 * count(*) / sum(count(*)) OVER (PARTITION BY date_format(apresentado_em, 'yyyy-MM')), 1) AS pct_do_mes
FROM camara.silver.proposicoes
WHERE apresentado_em IS NOT NULL
GROUP BY ALL
ORDER BY mes, proposicoes DESC;

-- COMMAND ----------

CREATE OR REPLACE TABLE camara.gold.proposicoes_por_dia
COMMENT 'Proposições apresentadas por dia, com o dia da semana (1 = domingo ... 7 = sábado). Fonte: camara.silver.proposicoes, com apresentado_em preenchido'
AS
SELECT
  CAST(apresentado_em AS DATE) AS data,
  dayofweek(apresentado_em) AS dia_semana,
  count(*) AS proposicoes
FROM camara.silver.proposicoes
WHERE apresentado_em IS NOT NULL
GROUP BY ALL
ORDER BY data;

-- COMMAND ----------

-- Conferência: cada Gold soma o mesmo que a Silver. Se não bater, o Job falha.
SELECT
  na_silver,
  por_tipo_mes,
  por_dia,
  assert_true(na_silver = por_tipo_mes AND na_silver = por_dia, 'Gold não bate com a Silver') AS bate
FROM (
  SELECT
    (SELECT count(*) FROM camara.silver.proposicoes WHERE apresentado_em IS NOT NULL) AS na_silver,
    (SELECT sum(proposicoes) FROM camara.gold.proposicoes_por_tipo_mes)               AS por_tipo_mes,
    (SELECT sum(proposicoes) FROM camara.gold.proposicoes_por_dia)                    AS por_dia
);
