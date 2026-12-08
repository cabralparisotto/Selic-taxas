# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03_silver · normalização econômica Brasil–Europa
# MAGIC
# MAGIC **Lakehouse Selic · Bronze → Silver**
# MAGIC
# MAGIC A Bronze preserva o que cada fonte respondeu. A Silver estabelece um contrato comum para que a Gold possa comparar Brasil e área do euro sem conhecer o formato de cada API.
# MAGIC
# MAGIC ## Promessas da Silver
# MAGIC
# MAGIC 1. **Grão:** uma linha por indicador, região e data de referência.
# MAGIC 2. **Tipo:** `data_referencia` é `DATE` e `valor` é `DOUBLE`.
# MAGIC 3. **Unidade:** cada linha informa frequência e unidade original; não há subtração nominal indevida.
# MAGIC 4. **Escopo:** registros inválidos vão para quarentena; registros válidos entram na tabela canônica.
# MAGIC 5. **Versão:** `MERGE` por chave natural e atualização somente quando o hash do registro muda.
# MAGIC
# MAGIC A Silver **não** calcula taxa real, não converte juros por câmbio e não subtrai o proxy de risco. Essas são decisões analíticas da Gold, depois que as séries estiverem alinhadas.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Estrutura e contrato da Silver
# MAGIC
# MAGIC A tabela canônica reúne as seis fontes em um contrato comum. A chave informativa é:
# MAGIC
# MAGIC ```text
# MAGIC (fonte, indicador, regiao, data_referencia)
# MAGIC ```
# MAGIC
# MAGIC O Unity Catalog documenta a chave; quem garante a unicidade na prática é a deduplicação antes do `MERGE`.
# MAGIC
# MAGIC O Change Data Feed fica habilitado desde a criação para registrar revisões futuras.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS selic;
# MAGIC CREATE SCHEMA  IF NOT EXISTS selic.silver;
# MAGIC CREATE TABLE IF NOT EXISTS selic.silver.indicadores (
# MAGIC   fonte             STRING NOT NULL,
# MAGIC   indicador         STRING NOT NULL,
# MAGIC   regiao            STRING NOT NULL,
# MAGIC   data_referencia   DATE NOT NULL,
# MAGIC   valor             DOUBLE,
# MAGIC   unidade           STRING,
# MAGIC   frequencia        STRING,
# MAGIC   moeda             STRING,
# MAGIC   origem            STRING,
# MAGIC   atualizado_em     TIMESTAMP,
# MAGIC   hash_registro     STRING,
# MAGIC   _source_file      STRING,
# MAGIC   _ingested_at      TIMESTAMP,
# MAGIC   CONSTRAINT pk_indicadores PRIMARY KEY (fonte, indicador, regiao, data_referencia)
# MAGIC ) USING DELTA
# MAGIC TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS selic.silver.indicadores_quarentena (
# MAGIC   fonte             STRING,
# MAGIC   indicador         STRING,
# MAGIC   regiao            STRING,
# MAGIC   data_referencia   DATE,
# MAGIC   valor             DOUBLE,
# MAGIC   motivo             STRING,
# MAGIC   _source_file      STRING,
# MAGIC   _ingested_at      TIMESTAMP,
# MAGIC   _quarantined_at   TIMESTAMP
# MAGIC ) USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Parâmetros e tabelas de entrada
# MAGIC
# MAGIC `fonte` é opcional para reprocessar apenas uma origem. O default `todas` normaliza as seis tabelas Bronze.
# MAGIC
# MAGIC Os nomes são derivados do mesmo catálogo que o `bronze_ingestao.py` criou. Nenhum caminho de arquivo é informado manualmente.

# COMMAND ----------

import json
from functools import reduce
from typing import Any, Dict, List

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DoubleType, StringType, StructField, StructType


dbutils.widgets.dropdown(
    "fonte",
    "todas",
    [
        "todas",
        "selic_bcb",
        "ipca_bcb",
        "juros_euro_ecb",
        "inflacao_euro_eurostat",
        "cambio_eur_brl_ecb",
        "risco_brasil_alemanha_worldbank",
    ],
)

FONTE_PARAM = dbutils.widgets.get("fonte").strip().lower()

FONTES = [
    "selic_bcb",
    "ipca_bcb",
    "juros_euro_ecb",
    "inflacao_euro_eurostat",
    "cambio_eur_brl_ecb",
    "risco_brasil_alemanha_worldbank",
]
FONTES_EXEC = FONTES if FONTE_PARAM == "todas" else [FONTE_PARAM]

if FONTE_PARAM != "todas" and FONTE_PARAM not in FONTES:
    raise ValueError(f"fonte inválida: {FONTE_PARAM}")

TABELA_SILVER = "selic.silver.indicadores"
TABELA_QUARENTENA = "selic.silver.indicadores_quarentena"

print(f"fontes selecionadas: {FONTES_EXEC}")
print(f"destino: {TABELA_SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Schema comum
# MAGIC
# MAGIC Todas as funções de normalização devem terminar exatamente com estas colunas. O `select(*COLUNAS)` no final de cada função funciona como uma conferência de contrato: uma coluna esquecida causa erro antes do `MERGE`.
# MAGIC
# MAGIC `regiao` usa códigos estáveis, não nomes exibidos:
# MAGIC
# MAGIC - `BR` para Brasil;
# MAGIC - `EA20` para área do euro;
# MAGIC - `BRA` e `DEU` no indicador de risco, pois são os códigos retornados pelo World Bank.

# COMMAND ----------

COLUNAS = [
    "fonte",
    "indicador",
    "regiao",
    "data_referencia",
    "valor",
    "unidade",
    "frequencia",
    "moeda",
    "origem",
    "atualizado_em",
    "hash_registro",
    "_source_file",
    "_ingested_at",
]
COLUNAS_SEM_HASH = [coluna for coluna in COLUNAS if coluna != "hash_registro"]

SCHEMA_ECB_OBS = ArrayType(
    StructType(
        [
            StructField("data_referencia", StringType(), True),
            StructField("valor", DoubleType(), True),
        ]
    )
)

SCHEMA_EUROSTAT_OBS = SCHEMA_ECB_OBS
SCHEMA_WORLD_BANK_OBS = ArrayType(
    StructType(
        [
            StructField("regiao", StringType(), True),
            StructField("data_referencia", StringType(), True),
            StructField("valor", DoubleType(), True),
        ]
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Utilitários de auditoria
# MAGIC
# MAGIC O hash é calculado depois da normalização. Assim, uma alteração no valor ou na unidade produz uma nova versão lógica, enquanto a mesma observação relida não gera atualização desnecessária.

# COMMAND ----------


def tabela_bronze(nome: str) -> DataFrame:
    tabela = f"selic.bronze.{nome}_raw"
    if not spark.catalog.tableExists(tabela):
        raise ValueError(f"tabela Bronze ausente: {tabela}; execute bronze_ingestao primeiro")
    return spark.table(tabela)


def adicionar_hash(df: DataFrame) -> DataFrame:
    payload = F.concat_ws(
        "|",
        *[
            F.coalesce(F.col(coluna).cast("STRING"), F.lit("<NULL>"))
            for coluna in [
                "fonte",
                "indicador",
                "regiao",
                "data_referencia",
                "valor",
                "unidade",
                "frequencia",
                "moeda",
            ]
        ],
    )
    return df.withColumn("hash_registro", F.sha2(payload, 256))


def contrato(df: DataFrame) -> DataFrame:
    return adicionar_hash(df.select(*COLUNAS_SEM_HASH)).select(*COLUNAS)


def timestamp_ingestao(df: DataFrame):
    return F.col("_ingested_at").cast("timestamp")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Normalizar BCB/SGS
# MAGIC
# MAGIC As séries do BCB têm uma linha por observação e os campos `data` e `valor`. A Selic diária é mantida em sua unidade de origem — percentual ao dia. O IPCA é percentual mensal.

# COMMAND ----------


def normalizar_selic_bcb() -> DataFrame:
    bruto = tabela_bronze("selic_bcb")
    return contrato(
        bruto.select(
            F.lit("selic_bcb").alias("fonte"),
            F.lit("selic_nominal").alias("indicador"),
            F.lit("BR").alias("regiao"),
            F.to_date("data", "dd/MM/yyyy").alias("data_referencia"),
            F.col("valor").cast("double").alias("valor"),
            F.lit("percentual ao dia").alias("unidade"),
            F.lit("diaria_dia_util").alias("frequencia"),
            F.lit("BRL").alias("moeda"),
            F.lit("Banco Central do Brasil — SGS série 11").alias("origem"),
            timestamp_ingestao(bruto).alias("atualizado_em"),
            F.col("_source_file"),
            F.col("_ingested_at"),
        )
    )


def normalizar_ipca_bcb() -> DataFrame:
    bruto = tabela_bronze("ipca_bcb")
    return contrato(
        bruto.select(
            F.lit("ipca_bcb").alias("fonte"),
            F.lit("ipca").alias("indicador"),
            F.lit("BR").alias("regiao"),
            F.to_date("data", "dd/MM/yyyy").alias("data_referencia"),
            F.col("valor").cast("double").alias("valor"),
            F.lit("percentual mensal").alias("unidade"),
            F.lit("mensal").alias("frequencia"),
            F.lit("BRL").alias("moeda"),
            F.lit("Banco Central do Brasil — SGS série 433").alias("origem"),
            timestamp_ingestao(bruto).alias("atualizado_em"),
            F.col("_source_file"),
            F.col("_ingested_at"),
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Normalizar ECB SDMX
# MAGIC
# MAGIC O ECB retorna SDMX-JSON. As observações ficam em `dataSets[0].series`, enquanto as datas são referenciadas por índices em `structure.dimensions.observation`.
# MAGIC
# MAGIC O parser abaixo transforma esse envelope em linhas sem alterar o JSON Bronze.

# COMMAND ----------


def parse_ecb_json(texto: str):
    if not texto:
        return []
    obj = json.loads(texto)
    dimensoes = obj.get("structure", {}).get("dimensions", {}).get("observation", [])
    tempos = []
    for dimensao in dimensoes:
        if dimensao.get("id") in ("TIME_PERIOD", "TIME"):
            categoria = dimensao.get("values", [])
            tempos = [item.get("id") for item in categoria]
            break

    resultado = []
    for dataset in obj.get("dataSets", []):
        for serie in dataset.get("series", {}).values():
            for indice, observacao in serie.get("observations", {}).items():
                posicao = int(indice)
                if posicao < len(tempos) and observacao:
                    resultado.append(
                        {"data_referencia": tempos[posicao], "valor": float(observacao[0])}
                    )
    return resultado


parse_ecb_udf = F.udf(parse_ecb_json, SCHEMA_ECB_OBS)


def normalizar_juros_euro_ecb() -> DataFrame:
    bruto = tabela_bronze("juros_euro_ecb")
    texto = bruto.withColumn("_json", F.to_json(F.struct(*[F.col(c) for c in bruto.columns])))
    return contrato(
        texto.withColumn("_observacoes", parse_ecb_udf("_json"))
        .withColumn("_observacao", F.explode("_observacoes"))
        .select(
            F.lit("juros_euro_ecb").alias("fonte"),
            F.lit("taxa_deposito_ecb").alias("indicador"),
            F.lit("EA20").alias("regiao"),
            F.to_date("_observacao.data_referencia").alias("data_referencia"),
            F.col("_observacao.valor").cast("double").alias("valor"),
            F.lit("percentual ao ano").alias("unidade"),
            F.lit("diaria_dia_util").alias("frequencia"),
            F.lit("EUR").alias("moeda"),
            F.lit("European Central Bank — Deposit Facility Rate").alias("origem"),
            timestamp_ingestao(bruto).alias("atualizado_em"),
            F.col("_source_file"),
            F.col("_ingested_at"),
        )
    )


def normalizar_cambio_eur_brl_ecb() -> DataFrame:
    bruto = tabela_bronze("cambio_eur_brl_ecb")
    texto = bruto.withColumn("_json", F.to_json(F.struct(*[F.col(c) for c in bruto.columns])))
    return contrato(
        texto.withColumn("_observacoes", parse_ecb_udf("_json"))
        .withColumn("_observacao", F.explode("_observacoes"))
        .select(
            F.lit("cambio_eur_brl_ecb").alias("fonte"),
            F.lit("eur_brl").alias("indicador"),
            F.lit("BR").alias("regiao"),
            F.to_date("_observacao.data_referencia").alias("data_referencia"),
            F.col("_observacao.valor").cast("double").alias("valor"),
            F.lit("BRL por EUR").alias("unidade"),
            F.lit("diaria").alias("frequencia"),
            F.lit("BRL_EUR").alias("moeda"),
            F.lit("European Central Bank — referência EUR/BRL").alias("origem"),
            timestamp_ingestao(bruto).alias("atualizado_em"),
            F.col("_source_file"),
            F.col("_ingested_at"),
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Normalizar Eurostat HICP
# MAGIC
# MAGIC O Eurostat devolve `value` como um mapa indexado e as categorias de tempo em `dimension.time.category`. O parser reconstrói o mês correspondente a cada posição.

# COMMAND ----------


def parse_eurostat_json(texto: str):
    if not texto:
        return []
    obj = json.loads(texto)
    indice_tempo = (
        obj.get("dimension", {})
        .get("time", {})
        .get("category", {})
        .get("index", {})
    )
    por_posicao = {int(posicao): periodo for periodo, posicao in indice_tempo.items()}
    valores = obj.get("value", {})
    return [
        {"data_referencia": f"{por_posicao[int(indice)]}-01", "valor": float(valor)}
        for indice, valor in valores.items()
        if int(indice) in por_posicao and valor is not None
    ]


parse_eurostat_udf = F.udf(parse_eurostat_json, SCHEMA_EUROSTAT_OBS)


def normalizar_inflacao_euro_eurostat() -> DataFrame:
    bruto = tabela_bronze("inflacao_euro_eurostat")
    texto = bruto.withColumn("_json", F.to_json(F.struct(*[F.col(c) for c in bruto.columns])))
    return contrato(
        texto.withColumn("_observacoes", parse_eurostat_udf("_json"))
        .withColumn("_observacao", F.explode("_observacoes"))
        .select(
            F.lit("inflacao_euro_eurostat").alias("fonte"),
            F.lit("hicp").alias("indicador"),
            F.lit("EA20").alias("regiao"),
            F.to_date("_observacao.data_referencia").alias("data_referencia"),
            F.col("_observacao.valor").cast("double").alias("valor"),
            F.lit("percentual em 12 meses").alias("unidade"),
            F.lit("mensal").alias("frequencia"),
            F.lit("EUR").alias("moeda"),
            F.lit("Eurostat — HICP annual rate of change").alias("origem"),
            timestamp_ingestao(bruto).alias("atualizado_em"),
            F.col("_source_file"),
            F.col("_ingested_at"),
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Normalizar risco World Bank
# MAGIC
# MAGIC O World Bank devolve `[metadados, registros]` e foi preservado como texto na Bronze. A função extrai os registros por país e ano.
# MAGIC
# MAGIC Este indicador é mantido como **proxy de risco de crédito sobre empréstimos**. Ele não será tratado como spread soberano puro.

# COMMAND ----------


def parse_world_bank_json(texto: str):
    if not texto:
        return []
    obj = json.loads(texto)
    registros = obj[1] if isinstance(obj, list) and len(obj) > 1 else []
    resultado = []
    for registro in registros:
        if registro.get("value") is not None:
            resultado.append(
                {
                    "regiao": registro.get("countryiso3code"),
                    "data_referencia": f"{registro.get('date')}-01-01",
                    "valor": float(registro["value"]),
                }
            )
    return resultado


parse_world_bank_udf = F.udf(parse_world_bank_json, SCHEMA_WORLD_BANK_OBS)


def normalizar_risco_brasil_alemanha_worldbank() -> DataFrame:
    bruto = tabela_bronze("risco_brasil_alemanha_worldbank")
    texto = bruto.withColumn("_json", F.col("value").cast("string"))
    return contrato(
        texto.withColumn("_observacoes", parse_world_bank_udf("_json"))
        .withColumn("_observacao", F.explode("_observacoes"))
        .select(
            F.lit("risco_brasil_alemanha_worldbank").alias("fonte"),
            F.lit("risk_premium_lending").alias("indicador"),
            F.col("_observacao.regiao").alias("regiao"),
            F.to_date("_observacao.data_referencia").alias("data_referencia"),
            F.col("_observacao.valor").cast("double").alias("valor"),
            F.lit("percentual").alias("unidade"),
            F.lit("anual").alias("frequencia"),
            F.lit("local").alias("moeda"),
            F.lit("World Bank / IMF — FR.INR.RISK").alias("origem"),
            timestamp_ingestao(bruto).alias("atualizado_em"),
            F.col("_source_file"),
            F.col("_ingested_at"),
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · Executar as normalizações
# MAGIC
# MAGIC Cada fonte tem uma função própria. O restante do pipeline — qualidade, deduplicação, quarentena e `MERGE` — é comum.

# COMMAND ----------

NORMALIZADORES = {
    "selic_bcb": normalizar_selic_bcb,
    "ipca_bcb": normalizar_ipca_bcb,
    "juros_euro_ecb": normalizar_juros_euro_ecb,
    "inflacao_euro_eurostat": normalizar_inflacao_euro_eurostat,
    "cambio_eur_brl_ecb": normalizar_cambio_eur_brl_ecb,
    "risco_brasil_alemanha_worldbank": normalizar_risco_brasil_alemanha_worldbank,
}

normalizados = [NORMALIZADORES[nome]() for nome in FONTES_EXEC]
origem = reduce(lambda esquerda, direita: esquerda.unionByName(direita), normalizados)

# A seleção explícita também garante que o contrato esteja completo.
origem = origem.select(*COLUNAS)
print(f"fontes normalizadas: {FONTES_EXEC}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9 · Qualidade: medir e decidir
# MAGIC
# MAGIC Regras escritas a partir do contrato:
# MAGIC
# MAGIC - chave sem nulo;
# MAGIC - data de referência não futura;
# MAGIC - valor finito e dentro de uma faixa ampla de plausibilidade (`-1000 < valor < 1000`), suficiente para detectar erro de parsing sem impor uma regra econômica rígida a todas as fontes;
# MAGIC - uma linha por chave dentro da origem.
# MAGIC
# MAGIC Linhas que violam a primeira, segunda ou terceira regra vão para quarentena e não entram na Silver. Duplicidade de chave é erro de pipeline: ela é resolvida pela versão mais recente antes do `MERGE`, mas a contagem é exibida para auditoria.

# COMMAND ----------

chave = ["fonte", "indicador", "regiao", "data_referencia"]

com_qualidade = (
    origem
    .withColumn(
        "_motivo",
        F.when(
            F.col("fonte").isNull()
            | F.col("indicador").isNull()
            | F.col("regiao").isNull()
            | F.col("data_referencia").isNull(),
            F.lit("chave com nulo"),
        )
        .when(F.col("data_referencia") > F.current_date(), F.lit("data futura"))
        .when(
            F.col("valor").isNull()
            | F.isnan("valor")
            | (F.col("valor") <= F.lit(-1000.0))
            | (F.col("valor") >= F.lit(1000.0)),
            F.lit("valor nulo, não finito ou fora da faixa ampla"),
        )
        .otherwise(F.lit(None).cast("string")),
    )
)

invalidos = com_qualidade.where(F.col("_motivo").isNotNull())
validos = com_qualidade.where(F.col("_motivo").isNull()).drop("_motivo")

print("linhas normalizadas:", origem.count())
print("linhas em quarentena:", invalidos.count())
invalidos.groupBy("_motivo").count().orderBy(F.desc("count")).show(truncate=False)

if invalidos.limit(1).count() > 0:
    (
        invalidos.select(
            *[F.col(c) for c in chave],
            "valor",
            "_motivo",
            "_source_file",
            "_ingested_at",
        )
        .withColumnRenamed("_motivo", "motivo")
        .withColumn("_quarantined_at", F.current_timestamp())
        .write.mode("append")
        .format("delta")
        .saveAsTable(TABELA_QUARENTENA)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10 · Uma linha por chave antes do MERGE
# MAGIC
# MAGIC Uma carga posterior pode trazer a mesma observação novamente. A janela abaixo escolhe uma única versão por chave, priorizando o registro com maior `_ingested_at`.
# MAGIC
# MAGIC O `MERGE` só atualiza quando o hash mudou. Portanto, reler a mesma observação não cria uma alteração Delta desnecessária; uma revisão de valor cria uma nova versão.

# COMMAND ----------

janela = Window.partitionBy(*chave).orderBy(
    F.col("_ingested_at").desc_nulls_last(),
    F.col("atualizado_em").desc_nulls_last(),
    F.col("hash_registro").desc(),
)

origem_merge = (
    validos
    .withColumn("_ordem", F.row_number().over(janela))
    .where(F.col("_ordem") == 1)
    .drop("_ordem")
    .select(*COLUNAS)
)

print("linhas válidas antes do MERGE:", origem_merge.count())
origem_merge.createOrReplaceTempView("origem_silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11 · MERGE idempotente
# MAGIC
# MAGIC A condição inclui a fonte, o indicador, a região e a data. Sem a fonte, uma chave coincidente entre origens poderia atualizar o registro errado.

# COMMAND ----------

spark.sql(f"""
MERGE INTO {TABELA_SILVER} AS t
USING origem_silver AS s
ON  t.fonte = s.fonte
AND t.indicador = s.indicador
AND t.regiao = s.regiao
AND t.data_referencia = s.data_referencia
WHEN MATCHED AND t.hash_registro <> s.hash_registro THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

print(f"MERGE concluído em {TABELA_SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 12 · Conferências finais
# MAGIC
# MAGIC Estas consultas mostram o grão, a cobertura por fonte e o histórico Delta. A Gold poderá usar somente esta tabela, sem conhecer os JSONs ou os endpoints.

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT fonte, indicador, regiao, frequencia, unidade,
               count(*) AS linhas,
               min(data_referencia) AS primeira_data,
               max(data_referencia) AS ultima_data
        FROM {TABELA_SILVER}
        GROUP BY fonte, indicador, regiao, frequencia, unidade
        ORDER BY fonte, indicador, regiao
    """)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   fonte,
# MAGIC   indicador,
# MAGIC   regiao,
# MAGIC   data_referencia,
# MAGIC   count(*) AS quantidade
# MAGIC FROM selic.silver.indicadores
# MAGIC GROUP BY fonte, indicador, regiao, data_referencia
# MAGIC HAVING count(*) > 1;

# COMMAND ----------

# DBTITLE 1,Quarentena: conferência
display(
    spark.sql("""
        SELECT motivo, count(*) AS linhas
        FROM selic.silver.indicadores_quarentena
        GROUP BY motivo
    """)
)

# COMMAND ----------

display(
    spark.sql(f"DESCRIBE HISTORY {TABELA_SILVER}").select(
        "version",
        "timestamp",
        "operation",
        F.col("operationMetrics")["numTargetRowsInserted"].alias("inseridas"),
        F.col("operationMetrics")["numTargetRowsUpdated"].alias("atualizadas"),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Próxima etapa: Gold
# MAGIC
# MAGIC A Gold poderá construir uma comparação econômica com regras explícitas:
# MAGIC
# MAGIC - taxa real brasileira: Selic alinhada ao IPCA;
# MAGIC - taxa real europeia: ECB DFR alinhado ao HICP;
# MAGIC - retorno em moeda comum: evolução de investimento e variação EUR/BRL;
# MAGIC - risco: indicador World Bank separado, identificado como proxy;
# MAGIC - nenhum percentual será convertido por câmbio multiplicando a taxa nominal.
# MAGIC
# MAGIC A Silver mantém as unidades e frequências originais para que essas decisões possam ser auditadas.