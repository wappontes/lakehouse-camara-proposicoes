# Lakehouse da Câmara: proposições legislativas no Databricks

Pipeline em camadas (medalhão) no Databricks Free Edition: da API de Dados Abertos da Câmara dos Deputados até duas tabelas Gold, orquestrado por um Job descrito em `databricks.yml`.

## A pergunta de negócio
**Quais tipos de proposição dominam a pauta da Câmara a cada mês, e em que dias elas são apresentadas?**

## A API
- Dados Abertos da Câmara dos Deputados, `https://dadosabertos.camara.leg.br/api/v2/proposicoes`. Sem chave.
- Fatia: **mês de apresentação** (`dataApresentacaoInicio` e `dataApresentacaoFim`). O parâmetro do projeto é `fatias` (`AAAA-MM`, separados por vírgula).
- Paginação: a resposta traz links `next` e `last`. A extração segue o `next` até acabar.
- Formato: a API devolve XML por padrão. O código pede JSON com o cabeçalho `Accept: application/json`.
- Total informado pela API: com `itens=1`, o número da última página é o total de itens da consulta. É a conferência "landing x API".
- Id estável: `id`. A listagem **não traz campo de atualização**, então a versão da linha é o momento da ingestão (ver decisões).

## Desenho das camadas
| Camada | Onde | O que guarda |
|---|---|---|
| landing | volume `camara.bronze.landing`, pasta `proposicoes/mes=AAAA-MM/` | o JSON da API, um arquivo por mês |
| bronze | `camara.bronze.proposicoes_raw` | uma linha por arquivo, com o array `dados` e as colunas `ingested_at` e `source_file`. Nada é tratado |
| silver | `camara.silver.proposicoes` | uma proposição por linha, tipada, com contrato (schema e comentários) |
| gold | `camara.gold.proposicoes_por_tipo_mes`, `camara.gold.proposicoes_por_dia` | respostas de negócio em SQL |

Notebooks (`notebooks/`): `01_bronze_ingestao.py`, `02_silver.py`, `03_gold.sql`. Job: `databricks.yml` (bronze, depois silver, depois gold).

## Decisões
- **Grão:** uma proposição por linha na Silver.
- **Chave:** `id`.
- **Versão:** `versao_em` = `ingested_at` da bronze, porque a API de listagem não informa data de atualização. O `MERGE` só atualiza quando a origem é mais nova.
- **Escopo:** todos os tipos de proposição apresentados nos meses carregados. Nenhum filtro. *(preencher: nº de linhas)*
- **Bronze parametrizada:** um notebook só; a fatia é o widget `fatias` e a landing sai dele.
- **Fuso:** a API não informa o fuso de `dataApresentacao`; o valor é guardado como veio.

## Data quality (Silver)
| Regra | Linhas que violam | Decisão |
|---|---|---|
| R1 `id` nulo | *(preencher)* | saem da Silver |
| R2 `id` repetido na origem | *(preencher)* | fica só a versão mais nova |
| R3 `apresentado_em` nulo ou fora do mês da fatia | *(preencher)* | ficam, com a marca `dq_fora_da_fatia` |
| R4 `ementa` nula ou vazia | *(preencher)* | ficam, com a marca `dq_ementa_vazia` |

## Conferências
- Landing x API: *(preencher: informado x recebido por mês)*
- Bronze x landing: *(preencher)*
- Silver x Bronze: *(preencher)*
- Gold x Silver: a última célula de `03_gold.sql` falha o Job se não bater.
- Idempotência: o 2º `MERGE` mexe em **0** linhas *(preencher a saída)*; a 2ª execução da bronze traz 0 linhas novas.

## Como rodar
Pré-requisitos: conta Databricks Free Edition, Databricks CLI 0.218 ou mais nova.

```bash
git clone https://github.com/<seu-usuario>/<repositorio>.git
cd <repositorio>
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile lakehouse
databricks bundle validate -p lakehouse
databricks bundle deploy   -p lakehouse
databricks bundle run pipeline_proposicoes -p lakehouse
# outros meses, sem editar o YAML:
databricks bundle run pipeline_proposicoes -p lakehouse --params fatias=2025-09,extrair=sim
```
Ou, sem CLI: clone o repositório em um Git folder do Databricks e rode os três notebooks em ordem.

## Resultado do Job
*(inserir print do run com as 3 tasks verdes)*

## Uso de IA
*(descrever como a IA foi usada e o que foi validado à mão)*
