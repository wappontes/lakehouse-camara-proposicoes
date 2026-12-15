# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver: uma proposição por linha, com contrato, data quality e MERGE
# MAGIC
# MAGIC **Grão:** uma linha por proposição (`id`). **Chave:** `id`.
# MAGIC **Versão:** a API de listagem não traz campo de atualização. O critério adotado é `versao_em` = momento em que
# MAGIC a linha foi ingerida na bronze (`ingested_at`). O `MERGE` só atualiza se a origem for mais nova; a mesma linha de novo não muda nada.
# MAGIC **Escopo:** todas as proposições devolvidas pela API para as fatias carregadas, de todos os tipos (nenhum filtro). A contagem é impressa abaixo.
# MAGIC
# MAGIC **Data quality (regras escritas a partir do dado; a decisão de cada uma fica na célula 3):**
# MAGIC | # | Regra | O que acontece |
# MAGIC |---|---|---|
# MAGIC | R1 | `id` nulo | a linha **sai** da Silver (sem id não há MERGE) |
# MAGIC | R2 | `id` repetido na origem | fica **só a versão mais nova** (`row_number`) |
# MAGIC | R3 | `apresentado_em` nulo ou fora do mês da fatia | a linha **fica com a marca** `dq_fora_da_fatia` |
# MAGIC | R4 | `ementa` nula ou vazia | a linha **fica com a marca** `dq_ementa_vazia` |
# MAGIC
# MAGIC Depois de rodar, olhe as contagens: se alguma regra não fizer sentido para o dado real, ajuste a regra e a decisão por escrito.

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOGO = "camara"
BRONZE = f"{CATALOGO}.bronze.proposicoes_raw"
SILVER = f"{CATALOGO}.silver.proposicoes"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver")

# COMMAND ----------

# 1. Contrato da tabela (schema explícito + comentários)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  id               BIGINT    COMMENT 'Identificador da proposição na API da Câmara (chave natural)',
  uri              STRING    COMMENT 'Endereço da proposição na API',
  sigla_tipo       STRING    COMMENT 'Sigla do tipo (PL, REQ, PEC ...)',
  cod_tipo         INT       COMMENT 'Código do tipo de proposição',
  numero           INT       COMMENT 'Número da proposição dentro do tipo e do ano',
  ano              INT       COMMENT 'Ano da proposição',
  ementa           STRING    COMMENT 'Resumo oficial da proposição',
  apresentado_em   TIMESTAMP COMMENT 'Data e hora de apresentação. A API não informa o fuso: tratado como hora local, sem conversão',
  fatia            STRING    COMMENT 'Mês (AAAA-MM) pedido à API, extraído do caminho do arquivo',
  dq_fora_da_fatia BOOLEAN   COMMENT 'R3: apresentado_em nulo ou fora do mês da fatia',
  dq_ementa_vazia  BOOLEAN   COMMENT 'R4: ementa nula ou vazia',
  versao_em        TIMESTAMP COMMENT 'Versão da linha: momento da ingestão na bronze. O MERGE só aceita versão mais nova',
  arquivo_origem   STRING    COMMENT 'Arquivo da landing de onde veio a linha'
)
COMMENT 'Grão: uma proposição por linha. Chave: id. Versão: versao_em. Escopo: todos os tipos de proposição apresentados nas fatias carregadas'
""")

# COMMAND ----------

# 2. Bronze -> linhas tipadas (explode o array "dados": um evento por linha)
eventos = (
    spark.table(BRONZE)
    .select(F.explode("dados").alias("p"), "ingested_at", "source_file")
    .select(
        F.col("p.id").cast("bigint").alias("id"),
        F.col("p.uri").cast("string").alias("uri"),
        F.col("p.siglaTipo").cast("string").alias("sigla_tipo"),
        F.col("p.codTipo").cast("int").alias("cod_tipo"),
        F.col("p.numero").cast("int").alias("numero"),
        F.col("p.ano").cast("int").alias("ano"),
        F.col("p.ementa").cast("string").alias("ementa"),
        F.to_timestamp(F.col("p.dataApresentacao"), "yyyy-MM-dd'T'HH:mm").alias("apresentado_em"),
        F.regexp_extract("source_file", r"mes=([0-9]{4}-[0-9]{2})", 1).alias("fatia"),
        F.col("ingested_at").alias("versao_em"),
        F.col("source_file").alias("arquivo_origem"),
    )
)

# COMMAND ----------

# 3. Data quality: quantas linhas violam cada regra e o que fazemos com elas
def soma(cond):
    return F.sum(F.when(cond, 1).otherwise(0))


fora_da_fatia = (
    F.col("apresentado_em").isNull()
    | (F.date_format("apresentado_em", "yyyy-MM") != F.col("fatia"))
)
ementa_vazia = F.trim(F.coalesce(F.col("ementa"), F.lit(""))) == ""

dq = eventos.agg(
    F.count("*").alias("linhas_na_origem"),
    soma(F.col("id").isNull()).alias("R1_id_nulo"),
    (F.count("id") - F.countDistinct("id")).alias("R2_id_repetido"),
    soma(fora_da_fatia).alias("R3_fora_da_fatia"),
    soma(ementa_vazia).alias("R4_ementa_vazia"),
).first()

print("Data quality (linhas que violam cada regra)")
print(f"  linhas na origem:        {dq.linhas_na_origem}")
print(f"  R1 id nulo:              {dq.R1_id_nulo}   -> saem da Silver")
print(f"  R2 id repetido:          {dq.R2_id_repetido}   -> fica só a versão mais nova")
print(f"  R3 fora da fatia:        {dq.R3_fora_da_fatia}   -> ficam, com dq_fora_da_fatia = true")
print(f"  R4 ementa vazia:         {dq.R4_ementa_vazia}   -> ficam, com dq_ementa_vazia = true")

# COMMAND ----------

# 4. Origem do MERGE: uma linha por id, a mais nova (evita DELTA_MULTIPLE_SOURCE_ROW_MATCHING...)
mais_nova = Window.partitionBy("id").orderBy(F.col("versao_em").desc(), F.col("arquivo_origem").desc())

origem = (
    eventos.where(F.col("id").isNotNull())                                  # R1
    .withColumn("_ordem", F.row_number().over(mais_nova))                   # R2
    .where("_ordem = 1")
    .drop("_ordem")
    .withColumn("dq_fora_da_fatia", fora_da_fatia)                          # R3
    .withColumn("dq_ementa_vazia", ementa_vazia)                            # R4
    .select(
        "id", "uri", "sigla_tipo", "cod_tipo", "numero", "ano", "ementa",
        "apresentado_em", "fatia", "dq_fora_da_fatia", "dq_ementa_vazia",
        "versao_em", "arquivo_origem",
    )
)
origem.createOrReplaceTempView("origem")
print(f"escopo: {origem.count()} proposições distintas na origem (todos os tipos)")

# COMMAND ----------

# 5. MERGE por id, só aceita versão mais nova. Rodamos duas vezes: o 2º tem que mexer em 0 linhas.
def rodar_merge():
    return spark.sql(f"""
        MERGE INTO {SILVER} AS t
        USING origem AS s
        ON t.id = s.id
        WHEN MATCHED AND s.versao_em > t.versao_em THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).first().asDict()


for vez in (1, 2):
    m = rodar_merge()
    print(f"MERGE #{vez}: afetadas={m.get('num_affected_rows')}  "
          f"inseridas={m.get('num_inserted_rows')}  atualizadas={m.get('num_updated_rows')}")

# COMMAND ----------

# 6. Conferência Silver x Bronze (e idempotência)
na_bronze = spark.table(BRONZE).agg(F.sum(F.size("dados"))).first()[0]
distintos_validos = origem.count()
na_silver = spark.table(SILVER).count()
print(f"proposições na bronze (com repetidas e id nulo): {na_bronze}")
print(f"ids distintos e válidos na origem:                {distintos_validos}")
print(f"linhas na Silver:                                  {na_silver}")
assert na_silver == distintos_validos, "Silver não bate com a origem"
