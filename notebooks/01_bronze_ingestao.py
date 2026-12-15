# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze: API da Câmara (proposições) -> landing -> Delta
# MAGIC
# MAGIC **O que faz:** baixa da API de Dados Abertos da Câmara as proposições **apresentadas** em cada mês pedido,
# MAGIC grava o JSON no volume `landing` (uma pasta `mes=AAAA-MM` por fatia) e carrega para a tabela Delta
# MAGIC `camara.bronze.proposicoes_raw` com Auto Loader. A bronze guarda o dado como chegou; só acrescenta
# MAGIC as colunas de controle `ingested_at` e `source_file`.
# MAGIC
# MAGIC **Parâmetros**
# MAGIC | Parâmetro | Valores | Significado |
# MAGIC |---|---|---|
# MAGIC | `fatias` | `AAAA-MM`, separados por vírgula | meses (fatia da API) a extrair. A pasta da landing sai deste valor |
# MAGIC | `extrair` | `sim` / `nao` | `sim` chama a API; `nao` só carrega o que já está na landing |
# MAGIC
# MAGIC **Conferências:** (1) total informado pela API x recebido, por fatia; (2) bronze x landing; (3) segunda execução = 0 linhas novas.
# MAGIC
# MAGIC **Observação:** a API não tem chave. O Auto Loader controla arquivos por caminho: reextrair um mês já carregado não traz revisões para a bronze.

# COMMAND ----------

# 0. Garantir a estrutura (boa prática da aula 2)
CATALOGO = "camara"
for comando in [
    f"CREATE CATALOG IF NOT EXISTS {CATALOGO}",
    f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.bronze",
    f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver",
    f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.gold",
    f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.landing",
    f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.checkpoints",
]:
    spark.sql(comando)

# COMMAND ----------

# 1. Parâmetros e constantes
import calendar
import json
import os
import re
import time
from urllib.parse import parse_qs, urlparse

import requests

dbutils.widgets.text("fatias", "2025-10,2025-11")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

FATIAS = [f.strip() for f in dbutils.widgets.get("fatias").split(",") if f.strip()]
EXTRAIR = dbutils.widgets.get("extrair") == "sim"

for f in FATIAS:
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", f):
        raise ValueError(f"fatia inválida: {f!r} (use AAAA-MM)")

API = "https://dadosabertos.camara.leg.br/api/v2"
HEADERS = {"Accept": "application/json"}   # sem isso a API devolve XML
ITENS = 100                                 # itens por página (confirme o máximo na documentação)
PAUSA = 0.5                                 # a API é pública e compartilhada

LANDING = f"/Volumes/{CATALOGO}/bronze/landing/proposicoes"
CKPT = f"/Volumes/{CATALOGO}/bronze/checkpoints/proposicoes_raw"
TABELA = f"{CATALOGO}.bronze.proposicoes_raw"

print(f"fatias={FATIAS}  extrair={EXTRAIR}")

# COMMAND ----------

# 2. Funções de extração (retry só em 429 e 5xx; 4xx falha na hora)


def chamar(url, params=None, tentativas=5):
    for i in range(tentativas):
        r = requests.get(url, params=params, headers=HEADERS, timeout=60)
        if r.status_code == 429 or r.status_code >= 500:
            time.sleep(2 ** i)              # 1, 2, 4, 8, 16 s
            continue
        r.raise_for_status()                # 400 e outros 4xx: falha na hora
        return r
    r.raise_for_status()


def janela_do_mes(fatia):
    ano, mes = int(fatia[:4]), int(fatia[5:7])
    ultimo_dia = calendar.monthrange(ano, mes)[1]
    return {
        "dataApresentacaoInicio": f"{fatia}-01",
        "dataApresentacaoFim": f"{fatia}-{ultimo_dia:02d}",
        "ordem": "ASC",
        "ordenarPor": "id",
    }


def _link(corpo, rel):
    return next((l["href"] for l in corpo.get("links", []) if l["rel"] == rel), None)


def total_informado_pela_api(janela):
    """Com itens=1, o número da última página é o total de itens da consulta."""
    corpo = chamar(f"{API}/proposicoes", {**janela, "itens": 1, "pagina": 1}).json()
    ultimo = _link(corpo, "last")
    if ultimo is None:
        return len(corpo["dados"])
    return int(parse_qs(urlparse(ultimo).query)["pagina"][0])


def baixar_fatia(janela):
    """Segue o link 'next' até acabar. Devolve a lista de proposições."""
    dados = []
    resposta = chamar(f"{API}/proposicoes", {**janela, "itens": ITENS, "pagina": 1})
    while True:
        corpo = resposta.json()
        dados.extend(corpo["dados"])
        proximo = _link(corpo, "next")
        if not proximo:
            return dados
        time.sleep(PAUSA)
        resposta = chamar(proximo)


# COMMAND ----------

# 3. Extração para a landing, conferida contra a API
falhas, resumo = [], []
if EXTRAIR:
    for fatia in FATIAS:
        try:
            janela = janela_do_mes(fatia)
            informado = total_informado_pela_api(janela)
            dados = baixar_fatia(janela)
            ids = [d["id"] for d in dados]
            if len(dados) != informado:
                raise ValueError(f"API informou {informado}, vieram {len(dados)}")
            if len(set(ids)) != len(ids):
                raise ValueError("há ids repetidos entre as páginas (paginação instável)")

            pasta = f"{LANDING}/mes={fatia}"
            os.makedirs(pasta, exist_ok=True)
            with open(f"{pasta}/proposicoes.json", "w", encoding="utf-8") as arq:
                json.dump({"dados": dados}, arq, ensure_ascii=False)

            resumo.append((fatia, informado, len(dados)))
            print(f"✓ {fatia}  informado={informado:,}  recebido={len(dados):,}".replace(",", "."))
        except Exception as erro:
            falhas.append((fatia, str(erro)))
            print(f"✗ {fatia}  {erro}")
    if falhas:
        raise Exception(f"{len(falhas)} fatia(s) falharam: {falhas}")
else:
    print("extrair = nao: usando o que já está na landing")

# COMMAND ----------

# 4. Landing -> Bronze com Auto Loader
from pyspark.sql import functions as F

antes = spark.table(TABELA).count() if spark.catalog.tableExists(TABELA) else 0

consulta = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiLine", "true")                    # 1 arquivo = 1 objeto {"dados": [...]}
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaLocation", f"{CKPT}/_schema")
    .load(LANDING)
    .withColumn("ingested_at", F.current_timestamp())
    .withColumn("source_file", F.col("_metadata.file_path"))
    .writeStream
    .option("checkpointLocation", CKPT)
    .trigger(availableNow=True)                     # processa o que há e para
    .toTable(TABELA)
)
consulta.awaitTermination()

r = spark.table(TABELA).agg(
    F.count("*").alias("linhas"), F.sum(F.size("dados")).alias("proposicoes")
).first()
print(TABELA)
print(f"  nesta execução:   {r.linhas - antes} linhas")
print(f"  total na tabela:  {r.linhas} linhas (1 por arquivo)")
print(f"  proposições:      {r.proposicoes:,}".replace(",", "."))

# COMMAND ----------

# 5. Conferência bronze x landing: proposições por fatia (compare com o 'recebido' da etapa 3)
spark.sql(f"""
    SELECT regexp_extract(source_file, 'mes=([0-9]{{4}}-[0-9]{{2}})', 1) AS fatia,
           size(dados) AS na_bronze
    FROM {TABELA}
    ORDER BY fatia
""").show()
