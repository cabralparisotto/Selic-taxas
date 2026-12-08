# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04_gold · perfil econômico Brasil–Europa
# MAGIC
# MAGIC **Lakehouse Selic · Silver → Gold**
# MAGIC
# MAGIC A Gold responde perguntas de negócio sem exigir que o analista conheça o formato das APIs ou escreva agregações sobre a Silver.
# MAGIC
# MAGIC ## Perguntas respondidas
# MAGIC
# MAGIC 1. **Como está o perfil mensal de juros, inflação, câmbio e risco do Brasil em comparação com a área do euro?**
# MAGIC 2. **Qual foi o resumo anual do diferencial de juros reais, ajustado pelo câmbio e pelo proxy de risco?**
# MAGIC
# MAGIC O leitor da Gold precisa conhecer somente duas tabelas de negócio:
# MAGIC
# MAGIC - `selic.gold.perfil_mensal_brasil_europa`: leitura mês a mês;
# MAGIC - `selic.gold.resumo_anual_brasil_europa`: leitura consolidada por ano.
# MAGIC
# MAGIC A conferência contra a Silver aparece no resultado do notebook e não é uma terceira tabela analítica.
# MAGIC
# MAGIC As fontes aparecem **lado a lado**, nunca somadas. O Brasil e a área do euro são comparados por métricas economicamente compatíveis:
# MAGIC
# MAGIC - Selic diária convertida para uma taxa anual aproximada;
# MAGIC - IPCA mensal anualizado;
# MAGIC - taxa de depósito do ECB, já anual;
# MAGIC - HICP europeu em 12 meses;
# MAGIC - câmbio médio EUR/BRL e sua variação;
# MAGIC - proxy de risco de crédito do World Bank, usado com ressalva e não como spread soberano puro.
# MAGIC
# MAGIC ## Decisão de reprocessamento
# MAGIC
# MAGIC A Gold é pequena e derivada. Por isso, cada execução usa `CREATE OR REPLACE TABLE ... AS SELECT`, recalculando a resposta inteira a partir da Silver. Isso não apaga a Bronze nem a Silver e mantém o histórico de versões Delta da Gold.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Parâmetros
# MAGIC
# MAGIC `data_inicio` e `data_fim` definem o escopo temporal da resposta. `dias_uteis_ano` documenta a convenção usada para anualizar a média diária da Selic.
# MAGIC
# MAGIC O padrão cobre todo o histórico carregado na Silver até uma data futura segura. Para uma execução reprodutível, recomenda-se informar explicitamente as datas do estudo.

# COMMAND ----------

from datetime import date

from pyspark.sql import functions as F


dbutils.widgets.text("data_inicio", "2000-01-01", "Data inicial (AAAA-MM-DD)")
dbutils.widgets.text("data_fim", "2099-12-31", "Data final (AAAA-MM-DD)")
dbutils.widgets.dropdown(
    "dias_uteis_ano",
    "252",
    ["252", "360"],
    "Dias para anualização da Selic",
)

DATA_INICIO = dbutils.widgets.get("data_inicio").strip()
DATA_FIM = dbutils.widgets.get("data_fim").strip()
DIAS_UTEIS_ANO = int(dbutils.widgets.get("dias_uteis_ano"))

try:
    date.fromisoformat(DATA_INICIO)
    date.fromisoformat(DATA_FIM)
except ValueError as erro:
    raise ValueError("data_inicio e data_fim devem estar no formato AAAA-MM-DD") from erro

if DATA_INICIO > DATA_FIM:
    raise ValueError("data_inicio não pode ser posterior a data_fim")

TABELA_SILVER = "selic.silver.indicadores"
TABELA_MENSAL = "selic.gold.perfil_mensal_brasil_europa"
TABELA_ANUAL = "selic.gold.resumo_anual_brasil_europa"

spark.sql("CREATE CATALOG IF NOT EXISTS selic")
spark.sql("CREATE SCHEMA IF NOT EXISTS selic.gold")

if not spark.catalog.tableExists(TABELA_SILVER):
    raise ValueError(
        f"Tabela Silver ausente: {TABELA_SILVER}. Execute bronze_ingestao.py e 03_silver.py primeiro."
    )

print(f"escopo: {DATA_INICIO} até {DATA_FIM}")
print(f"anualização da Selic: {DIAS_UTEIS_ANO} dias úteis")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Base mensal da Silver
# MAGIC
# MAGIC A base mantém `fonte` e `indicador` no agrupamento. Assim, os números não são somados entre países ou entre indicadores. A transformação para o formato lado a lado é feita somente depois, com agregações condicionais.
# MAGIC
# MAGIC O campo `soma_valor_silver` é mantido para a auditoria da Gold. Ele permite conferir quantas linhas e qual soma da Silver participaram de cada agregação.

# COMMAND ----------

spark.sql(
    f"""
    CREATE OR REPLACE TEMP VIEW silver_mensal AS
    SELECT
        CAST(date_trunc('MONTH', data_referencia) AS DATE) AS mes,
        fonte,
        indicador,
        AVG(valor) AS valor_medio,
        SUM(valor) AS soma_valor_silver,
        COUNT(*) AS linhas_silver,
        MIN(data_referencia) AS primeira_data,
        MAX(data_referencia) AS ultima_data
    FROM {TABELA_SILVER}
    WHERE data_referencia BETWEEN TO_DATE('{DATA_INICIO}') AND TO_DATE('{DATA_FIM}')
      AND indicador IN (
          'selic_nominal',
          'ipca',
          'taxa_deposito_ecb',
          'hicp',
          'eur_brl',
          'risk_premium_lending'
      )
    GROUP BY
        CAST(date_trunc('MONTH', data_referencia) AS DATE),
        fonte,
        indicador
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Gold mensal: perfil Brasil–Europa
# MAGIC
# MAGIC **Grão:** uma linha por mês.
# MAGIC
# MAGIC Esta tabela é a resposta principal para um analista. As fontes entram em colunas separadas com `FILTER (WHERE ...)`; não existe soma de Selic com ECB nem de IPCA com HICP.
# MAGIC
# MAGIC A taxa real é uma aproximação de Fisher:
# MAGIC
# MAGIC ```text
# MAGIC ((1 + taxa_nominal) / (1 + inflação) - 1) × 100
# MAGIC ```
# MAGIC
# MAGIC Para o Brasil, a Selic diária média é anualizada com 252 dias úteis e o IPCA mensal é anualizado com 12 meses. Para a Europa, a taxa do ECB e o HICP já estão em bases anuais compatíveis.
# MAGIC
# MAGIC O risco Brasil menos Alemanha é apresentado como **diferencial do proxy de risco de crédito sobre empréstimos**. Não deve ser interpretado isoladamente como spread soberano.

# COMMAND ----------

spark.sql(
    f"""
    CREATE OR REPLACE TABLE {TABELA_MENSAL}
    COMMENT 'Perfil mensal lado a lado de juros, inflação, câmbio e proxy de risco do Brasil e da área do euro.'
    AS
    WITH pivot AS (
        SELECT
            mes,
            MAX(valor_medio) FILTER (WHERE fonte = 'selic_bcb' AND indicador = 'selic_nominal') AS selic_diaria_media_pct,
            MAX(valor_medio) FILTER (WHERE fonte = 'ipca_bcb' AND indicador = 'ipca') AS ipca_mensal_pct,
            MAX(valor_medio) FILTER (WHERE fonte = 'juros_euro_ecb' AND indicador = 'taxa_deposito_ecb') AS ecb_deposito_pct_aa,
            MAX(valor_medio) FILTER (WHERE fonte = 'inflacao_euro_eurostat' AND indicador = 'hicp') AS hicp_pct_12m,
            MAX(valor_medio) FILTER (WHERE fonte = 'cambio_eur_brl_ecb' AND indicador = 'eur_brl') AS eur_brl_medio,
            MAX(valor_medio) FILTER (WHERE fonte = 'risco_brasil_alemanha_worldbank' AND indicador = 'risk_premium_lending' AND mes IS NOT NULL) AS risco_proxy_medio
        FROM silver_mensal
        GROUP BY mes
    ),
    risco_anual AS (
        SELECT
            YEAR(data_referencia) AS ano,
            MAX(valor) FILTER (WHERE regiao = 'BRA') AS risco_brasil_pct,
            MAX(valor) FILTER (WHERE regiao = 'DEU') AS risco_alemanha_pct
        FROM {TABELA_SILVER}
        WHERE fonte = 'risco_brasil_alemanha_worldbank'
          AND indicador = 'risk_premium_lending'
          AND data_referencia BETWEEN TO_DATE('{DATA_INICIO}') AND TO_DATE('{DATA_FIM}')
        GROUP BY YEAR(data_referencia)
    ),
    calculado AS (
        SELECT
            p.mes,
            YEAR(p.mes) AS ano,
            p.selic_diaria_media_pct,
            p.ipca_mensal_pct,
            CASE
                WHEN p.selic_diaria_media_pct IS NOT NULL
                THEN (POW(1 + p.selic_diaria_media_pct / 100, {DIAS_UTEIS_ANO}) - 1) * 100
            END AS selic_nominal_estimada_pct_aa,
            CASE
                WHEN p.ipca_mensal_pct IS NOT NULL
                THEN (POW(1 + p.ipca_mensal_pct / 100, 12) - 1) * 100
            END AS ipca_anualizado_pct_aa,
            p.ecb_deposito_pct_aa,
            p.hicp_pct_12m,
            p.eur_brl_medio,
            LAG(p.eur_brl_medio) OVER (ORDER BY p.mes) AS eur_brl_mes_anterior,
            r.risco_brasil_pct,
            r.risco_alemanha_pct
        FROM pivot p
        LEFT JOIN risco_anual r ON r.ano = YEAR(p.mes)
    )
    SELECT
        mes,
        ano,
        selic_diaria_media_pct,
        selic_nominal_estimada_pct_aa,
        ipca_mensal_pct,
        ipca_anualizado_pct_aa,
        CASE
            WHEN selic_nominal_estimada_pct_aa IS NOT NULL
             AND ipca_anualizado_pct_aa IS NOT NULL
            THEN ((1 + selic_nominal_estimada_pct_aa / 100)
                  / (1 + ipca_anualizado_pct_aa / 100) - 1) * 100
        END AS juros_reais_brasil_pct_aa,
        ecb_deposito_pct_aa,
        hicp_pct_12m,
        CASE
            WHEN ecb_deposito_pct_aa IS NOT NULL AND hicp_pct_12m IS NOT NULL
            THEN ((1 + ecb_deposito_pct_aa / 100)
                  / (1 + hicp_pct_12m / 100) - 1) * 100
        END AS juros_reais_europa_pct_aa,
        CASE
            WHEN selic_nominal_estimada_pct_aa IS NOT NULL
             AND ipca_anualizado_pct_aa IS NOT NULL
             AND ecb_deposito_pct_aa IS NOT NULL
             AND hicp_pct_12m IS NOT NULL
            THEN (
                ((1 + selic_nominal_estimada_pct_aa / 100)
                 / (1 + ipca_anualizado_pct_aa / 100) - 1) * 100
                - ((1 + ecb_deposito_pct_aa / 100)
                   / (1 + hicp_pct_12m / 100) - 1) * 100
            )
        END AS diferencial_juros_reais_brasil_menos_europa_pct,
        eur_brl_medio,
        CASE
            WHEN eur_brl_medio IS NOT NULL AND eur_brl_mes_anterior IS NOT NULL
            THEN (eur_brl_medio / eur_brl_mes_anterior - 1) * 100
        END AS variacao_mensal_eur_brl_pct,
        risco_brasil_pct,
        risco_alemanha_pct,
        CASE
            WHEN risco_brasil_pct IS NOT NULL AND risco_alemanha_pct IS NOT NULL
            THEN risco_brasil_pct - risco_alemanha_pct
        END AS diferencial_proxy_risco_brasil_menos_alemanha_pct,
        CASE
            WHEN selic_nominal_estimada_pct_aa IS NOT NULL
             AND ipca_anualizado_pct_aa IS NOT NULL
             AND ecb_deposito_pct_aa IS NOT NULL
             AND hicp_pct_12m IS NOT NULL
             AND risco_brasil_pct IS NOT NULL
             AND risco_alemanha_pct IS NOT NULL
            THEN (
                ((1 + selic_nominal_estimada_pct_aa / 100)
                 / (1 + ipca_anualizado_pct_aa / 100) - 1) * 100
                - ((1 + ecb_deposito_pct_aa / 100)
                   / (1 + hicp_pct_12m / 100) - 1) * 100
                - (risco_brasil_pct - risco_alemanha_pct)
            )
        END AS diferencial_real_ajustado_proxy_risco_pct,
        TO_TIMESTAMP('{DATA_INICIO}') AS escopo_inicio,
        TO_TIMESTAMP('{DATA_FIM}') AS escopo_fim,
        CURRENT_TIMESTAMP() AS atualizado_em
    FROM calculado
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Gold anual: resumo do perfil e do diferencial
# MAGIC
# MAGIC **Grão:** uma linha por ano.
# MAGIC
# MAGIC A tabela resume o comportamento mensal sem misturar as fontes. O câmbio é mostrado como média anual e como variação entre a média do primeiro e do último mês disponível no ano.

# COMMAND ----------

spark.sql(
    f"""
    CREATE OR REPLACE TABLE {TABELA_ANUAL}
    COMMENT 'Resumo anual lado a lado do perfil de juros reais, inflação, câmbio e risco Brasil–Europa.'
    AS
    WITH base AS (
        SELECT *
        FROM {TABELA_MENSAL}
    ),
    extremidades AS (
        SELECT
            ano,
            MIN_BY(eur_brl_medio, mes) AS eur_brl_primeiro_mes,
            MAX_BY(eur_brl_medio, mes) AS eur_brl_ultimo_mes
        FROM base
        GROUP BY ano
    )
    SELECT
        b.ano,
        COUNT(*) AS meses_com_dados,
        AVG(b.selic_nominal_estimada_pct_aa) AS selic_nominal_media_pct_aa,
        AVG(b.juros_reais_brasil_pct_aa) AS juros_reais_brasil_medio_pct_aa,
        AVG(b.ecb_deposito_pct_aa) AS ecb_deposito_medio_pct_aa,
        AVG(b.juros_reais_europa_pct_aa) AS juros_reais_europa_medio_pct_aa,
        AVG(b.diferencial_juros_reais_brasil_menos_europa_pct) AS diferencial_juros_reais_medio_pct,
        AVG(b.ipca_anualizado_pct_aa) AS ipca_anualizado_medio_pct_aa,
        AVG(b.hicp_pct_12m) AS hicp_medio_pct_12m,
        AVG(b.eur_brl_medio) AS eur_brl_medio,
        e.eur_brl_primeiro_mes,
        e.eur_brl_ultimo_mes,
        CASE
            WHEN e.eur_brl_primeiro_mes IS NOT NULL
             AND e.eur_brl_ultimo_mes IS NOT NULL
            THEN (e.eur_brl_ultimo_mes / e.eur_brl_primeiro_mes - 1) * 100
        END AS variacao_eur_brl_no_ano_pct,
        AVG(b.risco_brasil_pct) AS risco_brasil_medio_pct,
        AVG(b.risco_alemanha_pct) AS risco_alemanha_medio_pct,
        AVG(b.diferencial_proxy_risco_brasil_menos_alemanha_pct) AS diferencial_proxy_risco_medio_pct,
        AVG(b.diferencial_real_ajustado_proxy_risco_pct) AS diferencial_real_ajustado_proxy_risco_medio_pct,
        MIN(b.mes) AS primeira_competencia,
        MAX(b.mes) AS ultima_competencia,
        TO_TIMESTAMP('{DATA_INICIO}') AS escopo_inicio,
        TO_TIMESTAMP('{DATA_FIM}') AS escopo_fim,
        CURRENT_TIMESTAMP() AS atualizado_em
    FROM base b
    LEFT JOIN extremidades e ON e.ano = b.ano
    GROUP BY
        b.ano,
        e.eur_brl_primeiro_mes,
        e.eur_brl_ultimo_mes
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Auditoria: conferência contra a Silver
# MAGIC
# MAGIC A Gold não deve perder linhas silenciosamente. Esta conferência compara, por fonte e indicador, as linhas e a soma de `valor` diretamente na Silver com a mesma base mensal usada para gerar as tabelas analíticas. Ela é exibida no notebook e não é criada como uma terceira tabela de negócio.
# MAGIC
# MAGIC A soma não é uma soma entre fontes: cada linha de auditoria corresponde a uma fonte e a um indicador isolados.

# COMMAND ----------

auditoria_gold = spark.sql(
    f"""
    SELECT
        CAST(date_trunc('MONTH', s.data_referencia) AS DATE) AS mes,
        s.fonte,
        s.indicador,
        COUNT(*) AS linhas_silver,
        SUM(s.valor) AS soma_valor_silver,
        b.linhas_silver AS linhas_base_gold,
        b.soma_valor_silver AS soma_valor_base_gold,
        COUNT(*) - b.linhas_silver AS diferenca_linhas,
        SUM(s.valor) - b.soma_valor_silver AS diferenca_soma,
        CASE
            WHEN COUNT(*) = b.linhas_silver
             AND ABS(COALESCE(SUM(s.valor), 0) - COALESCE(b.soma_valor_silver, 0)) < 0.0000001
            THEN 'OK'
            ELSE 'DIVERGENTE'
        END AS status_conferencia,
        CURRENT_TIMESTAMP() AS conferido_em
    FROM {TABELA_SILVER} s
    INNER JOIN silver_mensal b
        ON b.mes = CAST(date_trunc('MONTH', s.data_referencia) AS DATE)
       AND b.fonte = s.fonte
       AND b.indicador = s.indicador
    WHERE s.data_referencia BETWEEN TO_DATE('{DATA_INICIO}') AND TO_DATE('{DATA_FIM}')
      AND s.indicador IN (
          'selic_nominal',
          'ipca',
          'taxa_deposito_ecb',
          'hicp',
          'eur_brl',
          'risk_premium_lending'
      )
    GROUP BY
        CAST(date_trunc('MONTH', s.data_referencia) AS DATE),
        s.fonte,
        s.indicador,
        b.linhas_silver,
        b.soma_valor_silver
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Conferências finais
# MAGIC
# MAGIC Estas consultas devem ser verificadas após cada execução do Job. A conferência deve retornar apenas `OK`; qualquer divergência indica que a transformação da Gold não reproduziu exatamente o escopo da Silver.

# COMMAND ----------

print(f"Gold mensal criada: {TABELA_MENSAL}")
print(f"Gold anual criada: {TABELA_ANUAL}")

print("\nCobertura da Gold mensal:")
display(
    spark.sql(
        f"""
        SELECT
            COUNT(*) AS meses,
            MIN(mes) AS primeira_competencia,
            MAX(mes) AS ultima_competencia,
            SUM(CASE WHEN juros_reais_brasil_pct_aa IS NOT NULL THEN 1 ELSE 0 END) AS meses_com_real_brasil,
            SUM(CASE WHEN juros_reais_europa_pct_aa IS NOT NULL THEN 1 ELSE 0 END) AS meses_com_real_europa
        FROM {TABELA_MENSAL}
        """
    )
)

print("\nResultado da auditoria:")
display(
    auditoria_gold.groupBy("status_conferencia")
    .count()
    .withColumnRenamed("count", "grupos")
    .orderBy("status_conferencia")
)

print("\nAmostra lado a lado:")
display(
    spark.sql(
        f"""
        SELECT
            mes,
            selic_nominal_estimada_pct_aa,
            juros_reais_brasil_pct_aa,
            ecb_deposito_pct_aa,
            juros_reais_europa_pct_aa,
            diferencial_juros_reais_brasil_menos_europa_pct,
            eur_brl_medio,
            diferencial_proxy_risco_brasil_menos_alemanha_pct,
            diferencial_real_ajustado_proxy_risco_pct
        FROM {TABELA_MENSAL}
        ORDER BY mes DESC
        LIMIT 12
        """
    )
)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS selic;
# MAGIC CREATE SCHEMA IF NOT EXISTS selic.gold;
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- PERGUNTA 1
# MAGIC -- Como juros, inflação, câmbio e risco evoluem mês a mês?
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE TABLE selic.gold.perfil_mensal_brasil_europa
# MAGIC COMMENT 'Perfil mensal do Brasil e da Europa por fonte, indicador e região. As fontes são lidas lado a lado na consulta seguinte.'
# MAGIC AS
# MAGIC SELECT
# MAGIC     CAST(date_trunc('MONTH', data_referencia) AS DATE) AS mes,
# MAGIC     fonte,
# MAGIC     indicador,
# MAGIC     regiao,
# MAGIC     CASE
# MAGIC         WHEN indicador = 'selic_nominal'
# MAGIC             THEN (POW(1 + AVG(valor) / 100, 252) - 1) * 100
# MAGIC         WHEN indicador = 'ipca'
# MAGIC             THEN (POW(1 + AVG(valor) / 100, 12) - 1) * 100
# MAGIC         ELSE AVG(valor)
# MAGIC     END AS valor_gold,
# MAGIC     AVG(valor) AS valor_medio_silver,
# MAGIC     SUM(valor) AS soma_valor_silver,
# MAGIC     COUNT(*) AS linhas_silver,
# MAGIC     MIN(data_referencia) AS primeira_data,
# MAGIC     MAX(data_referencia) AS ultima_data
# MAGIC FROM selic.silver.indicadores
# MAGIC WHERE indicador IN (
# MAGIC     'selic_nominal',
# MAGIC     'ipca',
# MAGIC     'taxa_deposito_ecb',
# MAGIC     'hicp',
# MAGIC     'eur_brl',
# MAGIC     'risk_premium_lending'
# MAGIC )
# MAGIC GROUP BY ALL
# MAGIC ORDER BY mes, fonte, indicador, regiao;
# MAGIC
# MAGIC -- Resposta pronta para leitura mensal.
# MAGIC SELECT
# MAGIC     mes,
# MAGIC     MAX(valor_gold) FILTER (
# MAGIC         WHERE fonte = 'selic_bcb' AND indicador = 'selic_nominal'
# MAGIC     ) AS selic_nominal_pct_aa,
# MAGIC     MAX(valor_gold) FILTER (
# MAGIC         WHERE fonte = 'ipca_bcb' AND indicador = 'ipca'
# MAGIC     ) AS ipca_pct_aa,
# MAGIC     MAX(valor_gold) FILTER (
# MAGIC         WHERE fonte = 'juros_euro_ecb' AND indicador = 'taxa_deposito_ecb'
# MAGIC     ) AS ecb_deposito_pct_aa,
# MAGIC     MAX(valor_gold) FILTER (
# MAGIC         WHERE fonte = 'inflacao_euro_eurostat' AND indicador = 'hicp'
# MAGIC     ) AS hicp_pct_12m,
# MAGIC     MAX(valor_gold) FILTER (
# MAGIC         WHERE fonte = 'cambio_eur_brl_ecb' AND indicador = 'eur_brl'
# MAGIC     ) AS eur_brl_medio,
# MAGIC     MAX(valor_gold) FILTER (
# MAGIC         WHERE fonte = 'risco_brasil_alemanha_worldbank'
# MAGIC           AND indicador = 'risk_premium_lending'
# MAGIC           AND regiao = 'BRA'
# MAGIC     ) AS risco_brasil_pct,
# MAGIC     MAX(valor_gold) FILTER (
# MAGIC         WHERE fonte = 'risco_brasil_alemanha_worldbank'
# MAGIC           AND indicador = 'risk_premium_lending'
# MAGIC           AND regiao = 'DEU'
# MAGIC     ) AS risco_alemanha_pct,
# MAGIC     (
# MAGIC         MAX(valor_gold) FILTER (
# MAGIC             WHERE fonte = 'selic_bcb' AND indicador = 'selic_nominal'
# MAGIC         )
# MAGIC         - MAX(valor_gold) FILTER (
# MAGIC             WHERE fonte = 'juros_euro_ecb' AND indicador = 'taxa_deposito_ecb'
# MAGIC         )
# MAGIC     ) AS diferencial_juros_nominais_pct_aa,
# MAGIC     (
# MAGIC         MAX(valor_gold) FILTER (
# MAGIC             WHERE fonte = 'risco_brasil_alemanha_worldbank'
# MAGIC               AND indicador = 'risk_premium_lending'
# MAGIC               AND regiao = 'BRA'
# MAGIC         )
# MAGIC         - MAX(valor_gold) FILTER (
# MAGIC             WHERE fonte = 'risco_brasil_alemanha_worldbank'
# MAGIC               AND indicador = 'risk_premium_lending'
# MAGIC               AND regiao = 'DEU'
# MAGIC         )
# MAGIC     ) AS diferencial_proxy_risco_pct
# MAGIC FROM selic.gold.perfil_mensal_brasil_europa
# MAGIC GROUP BY mes
# MAGIC ORDER BY mes;
# MAGIC
# MAGIC -- Conferência da soma mensal contra a Silver.
# MAGIC SELECT
# MAGIC     g.mes,
# MAGIC     g.fonte,
# MAGIC     g.indicador,
# MAGIC     g.regiao,
# MAGIC     g.linhas_silver AS linhas_gold,
# MAGIC     COUNT(s.data_referencia) AS linhas_silver,
# MAGIC     g.soma_valor_silver AS soma_gold,
# MAGIC     SUM(s.valor) AS soma_silver,
# MAGIC     CASE
# MAGIC         WHEN g.linhas_silver = COUNT(s.data_referencia)
# MAGIC          AND ABS(COALESCE(g.soma_valor_silver, 0) - COALESCE(SUM(s.valor), 0)) < 0.0000001
# MAGIC         THEN 'OK'
# MAGIC         ELSE 'DIVERGENTE'
# MAGIC     END AS status_conferencia
# MAGIC FROM selic.gold.perfil_mensal_brasil_europa g
# MAGIC LEFT JOIN selic.silver.indicadores s
# MAGIC     ON s.fonte = g.fonte
# MAGIC    AND s.indicador = g.indicador
# MAGIC    AND s.regiao = g.regiao
# MAGIC    AND CAST(date_trunc('MONTH', s.data_referencia) AS DATE) = g.mes
# MAGIC GROUP BY ALL
# MAGIC ORDER BY g.mes, g.fonte, g.indicador, g.regiao;

# COMMAND ----------

# DBTITLE 1,PERGUNTA 2 · perfil anual do diferencial Brasil–Europa
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- PERGUNTA 2
# MAGIC -- Qual foi o perfil anual do diferencial Brasil–Europa?
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE TABLE selic.gold.perfil_anual_brasil_europa
# MAGIC COMMENT 'Perfil anual do Brasil e da Europa por fonte, indicador e região. As fontes são lidas lado a lado na consulta seguinte.'
# MAGIC AS
# MAGIC SELECT
# MAGIC     YEAR(data_referencia) AS ano,
# MAGIC     fonte,
# MAGIC     indicador,
# MAGIC     regiao,
# MAGIC     CASE
# MAGIC         WHEN indicador = 'selic_nominal'
# MAGIC             THEN (POW(1 + AVG(valor) / 100, 252) - 1) * 100
# MAGIC         WHEN indicador = 'ipca'
# MAGIC             THEN (POW(1 + AVG(valor) / 100, 12) - 1) * 100
# MAGIC         ELSE AVG(valor)
# MAGIC     END AS valor_gold,
# MAGIC     AVG(valor) AS valor_medio_silver,
# MAGIC     SUM(valor) AS soma_valor_silver,
# MAGIC     COUNT(*) AS linhas_silver,
# MAGIC     MIN(data_referencia) AS primeira_data,
# MAGIC     MAX(data_referencia) AS ultima_data
# MAGIC FROM selic.silver.indicadores
# MAGIC WHERE indicador IN (
# MAGIC     'selic_nominal',
# MAGIC     'ipca',
# MAGIC     'taxa_deposito_ecb',
# MAGIC     'hicp',
# MAGIC     'eur_brl',
# MAGIC     'risk_premium_lending'
# MAGIC )
# MAGIC GROUP BY ALL
# MAGIC ORDER BY ano, fonte, indicador, regiao;
# MAGIC
# MAGIC -- Resposta pronta para leitura anual.
# MAGIC SELECT
# MAGIC     ano,
# MAGIC     MAX(valor_gold) FILTER (
# MAGIC         WHERE fonte = 'selic_bcb' AND indicador = 'selic_nominal'
# MAGIC     ) AS selic_nominal_pct_aa,
# MAGIC     MAX(valor_gold) FILTER (
# MAGIC         WHERE fonte = 'ipca_bcb' AND indicador = 'ipca'
# MAGIC     ) AS ipca_pct_aa,
# MAGIC     MAX(valor_gold) FILTER (
# MAGIC         WHERE fonte = 'juros_euro_ecb' AND indicador = 'taxa_deposito_ecb'
# MAGIC     ) AS ecb_deposito_pct_aa,
# MAGIC     MAX(valor_gold) FILTER (
# MAGIC         WHERE fonte = 'inflacao_euro_eurostat' AND indicador = 'hicp'
# MAGIC     ) AS hicp_pct_12m,
# MAGIC     MAX(valor_gold) FILTER (
# MAGIC         WHERE fonte = 'cambio_eur_brl_ecb' AND indicador = 'eur_brl'
# MAGIC     ) AS eur_brl_medio,
# MAGIC     MAX(valor_gold) FILTER (
# MAGIC         WHERE fonte = 'risco_brasil_alemanha_worldbank'
# MAGIC           AND indicador = 'risk_premium_lending'
# MAGIC           AND regiao = 'BRA'
# MAGIC     ) AS risco_brasil_pct,
# MAGIC     MAX(valor_gold) FILTER (
# MAGIC         WHERE fonte = 'risco_brasil_alemanha_worldbank'
# MAGIC           AND indicador = 'risk_premium_lending'
# MAGIC           AND regiao = 'DEU'
# MAGIC     ) AS risco_alemanha_pct,
# MAGIC     (
# MAGIC         MAX(valor_gold) FILTER (
# MAGIC             WHERE fonte = 'selic_bcb' AND indicador = 'selic_nominal'
# MAGIC         )
# MAGIC         - MAX(valor_gold) FILTER (
# MAGIC             WHERE fonte = 'juros_euro_ecb' AND indicador = 'taxa_deposito_ecb'
# MAGIC         )
# MAGIC     ) AS diferencial_juros_nominais_pct_aa,
# MAGIC     (
# MAGIC         MAX(valor_gold) FILTER (
# MAGIC             WHERE fonte = 'risco_brasil_alemanha_worldbank'
# MAGIC               AND indicador = 'risk_premium_lending'
# MAGIC               AND regiao = 'BRA'
# MAGIC         )
# MAGIC         - MAX(valor_gold) FILTER (
# MAGIC             WHERE fonte = 'risco_brasil_alemanha_worldbank'
# MAGIC               AND indicador = 'risk_premium_lending'
# MAGIC               AND regiao = 'DEU'
# MAGIC         )
# MAGIC     ) AS diferencial_proxy_risco_pct
# MAGIC FROM selic.gold.perfil_anual_brasil_europa
# MAGIC GROUP BY ano
# MAGIC ORDER BY ano;
# MAGIC
# MAGIC -- Conferência da soma anual contra a Silver.
# MAGIC SELECT
# MAGIC     g.ano,
# MAGIC     g.fonte,
# MAGIC     g.indicador,
# MAGIC     g.regiao,
# MAGIC     g.linhas_silver AS linhas_gold,
# MAGIC     COUNT(s.data_referencia) AS linhas_silver,
# MAGIC     g.soma_valor_silver AS soma_gold,
# MAGIC     SUM(s.valor) AS soma_silver,
# MAGIC     CASE
# MAGIC         WHEN g.linhas_silver = COUNT(s.data_referencia)
# MAGIC          AND ABS(COALESCE(g.soma_valor_silver, 0) - COALESCE(SUM(s.valor), 0)) < 0.0000001
# MAGIC         THEN 'OK'
# MAGIC         ELSE 'DIVERGENTE'
# MAGIC     END AS status_conferencia
# MAGIC FROM selic.gold.perfil_anual_brasil_europa g
# MAGIC LEFT JOIN selic.silver.indicadores s
# MAGIC     ON s.fonte = g.fonte
# MAGIC    AND s.indicador = g.indicador
# MAGIC    AND s.regiao = g.regiao
# MAGIC    AND YEAR(s.data_referencia) = g.ano
# MAGIC GROUP BY ALL
# MAGIC ORDER BY g.ano, g.fonte, g.indicador, g.regiao;