# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # bronze_ingestao · Selic e condições financeiras Brasil–Europa
# MAGIC
# MAGIC **Lakehouse comparativo · notebook único de ingestão**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `fonte` · `ano` · `extrair` |
# MAGIC | **Fatia da API** | `ano`, dividido em meses quando a fonte é diária/mensal |
# MAGIC | **Entra** | API pública BCB/SGS, ECB Data Portal, Eurostat ou World Bank |
# MAGIC | **Sai** | landing e tabela Bronze derivadas automaticamente da fonte |
# MAGIC | **Regra** | nenhuma landing, tabela ou checkpoint é digitada manualmente |
# MAGIC
# MAGIC Este notebook substitui os antigos `01_extract` e `02_bronze` do estudo da Selic.
# MAGIC
# MAGIC ## Por que não comparar os números nominais diretamente?
# MAGIC
# MAGIC Uma Selic de 10% a.a. e uma taxa do ECB de 3% a.a. não são, sozinhas, uma comparação econômica completa. O estudo também precisa considerar inflação, moeda e risco.
# MAGIC
# MAGIC Por isso, o notebook ingere os dados brutos necessários:
# MAGIC
# MAGIC - **Selic nominal brasileira:** BCB/SGS série 11;
# MAGIC - **inflação brasileira:** IPCA BCB/SGS série 433;
# MAGIC - **taxa de política monetária europeia:** ECB Deposit Facility Rate;
# MAGIC - **inflação europeia:** HICP anualizado mensal da área do euro, Eurostat;
# MAGIC - **câmbio:** taxa de referência EUR/BRL do ECB;
# MAGIC - **risco:** proxy anual de prêmio de risco de crédito, World Bank/IMF, para Brasil e Alemanha.
# MAGIC
# MAGIC A Bronze não calcula a taxa real nem subtrai risco. Ela preserva as respostas das fontes. A Silver/Gold fará os alinhamentos de frequência, inflação, câmbio e risco com regras explícitas.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Garantir a estrutura
# MAGIC
# MAGIC A criação é idempotente e pode ser executada em um workspace novo.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS selic;
# MAGIC CREATE SCHEMA  IF NOT EXISTS selic.bronze;
# MAGIC CREATE VOLUME  IF NOT EXISTS selic.bronze.landing;
# MAGIC CREATE VOLUME  IF NOT EXISTS selic.bronze.checkpoints;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Fontes e parâmetros
# MAGIC
# MAGIC O widget `fonte` escolhe qual componente será ingerido. A partir dele, o código deriva:
# MAGIC
# MAGIC ```text
# MAGIC /Volumes/selic/bronze/landing/<fonte>/ano=<ano>/
# MAGIC /Volumes/selic/bronze/checkpoints/<fonte>/
# MAGIC selic.bronze.<fonte>_raw
# MAGIC ```
# MAGIC
# MAGIC Assim, a troca de fonte nunca reutiliza por engano o checkpoint, o schema ou a tabela de outra fonte.

# COMMAND ----------

import json
import os
import time
from datetime import date, datetime

import requests
from pyspark.sql import functions as F


FONTES = {
    "selic_bcb": {
        "tipo": "bcb_sgs",
        "api": "https://api.bcb.gov.br/dados/serie/bcdata.sgs.11/dados",
        "descricao": "Selic nominal diária — BCB/SGS série 11",
    },
    "ipca_bcb": {
        "tipo": "bcb_sgs",
        "api": "https://api.bcb.gov.br/dados/serie/bcdata.sgs.433/dados",
        "descricao": "IPCA mensal — BCB/SGS série 433",
    },
    "juros_euro_ecb": {
        "tipo": "ecb_sdmx",
        "api": "https://data-api.ecb.europa.eu/service/data/FM/D.U2.EUR.4F.KR.DFR.LEV",
        "descricao": "Deposit Facility Rate — ECB, percentual ao ano",
    },
    "inflacao_euro_eurostat": {
        "tipo": "eurostat_hicp",
        "api": "https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/prc_hicp_manr",
        "descricao": "HICP mensal, variação anual, área do euro EA20",
    },
    "cambio_eur_brl_ecb": {
        "tipo": "ecb_sdmx",
        "api": "https://data-api.ecb.europa.eu/service/data/EXR/D.BRL.EUR.SP00.A",
        "descricao": "BRL por EUR — taxa de referência do ECB",
    },
    "risco_brasil_alemanha_worldbank": {
        "tipo": "worldbank_risk",
        "api": "https://api.worldbank.org/v2/country/BRA;DEU/indicator/FR.INR.RISK",
        "descricao": "Proxy anual de risk premium on lending para Brasil e Alemanha",
        "formato_bronze": "text",
    },
}


dbutils.widgets.dropdown("fonte", "selic_bcb", list(FONTES))
dbutils.widgets.text("ano", "2025")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

FONTE = dbutils.widgets.get("fonte").strip().lower()
ANO = int(dbutils.widgets.get("ano"))
EXTRAIR = dbutils.widgets.get("extrair") == "sim"

if FONTE not in FONTES:
    raise ValueError(f"fonte inválida: {FONTE!r}; opções: {list(FONTES)}")
if ANO < 1999 or ANO > date.today().year + 1:
    raise ValueError(f"ano fora do intervalo esperado: {ANO}")

CFG = FONTES[FONTE]
LANDING = f"/Volumes/selic/bronze/landing/{FONTE}/ano={ANO}"
CHECKPOINT = f"/Volumes/selic/bronze/checkpoints/{FONTE}"
SCHEMA_LOCATION = f"{CHECKPOINT}/_schema"
TABELA = f"selic.bronze.{FONTE}_raw"

print(f"fonte={FONTE}  ano={ANO}  extrair={EXTRAIR}")
print(f"descrição: {CFG['descricao']}")
print(f"api:        {CFG['api']}")
print(f"landing:    {LANDING}/")
print(f"checkpoint: {CHECKPOINT}")
print(f"tabela:     {TABELA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Unidade econômica de cada série
# MAGIC
# MAGIC A fonte e a unidade não são intercambiáveis:
# MAGIC
# MAGIC - a Selic é uma taxa nominal brasileira diária;
# MAGIC - o IPCA 433 é uma variação mensal de preços;
# MAGIC - o ECB DFR é percentual anual da área do euro;
# MAGIC - o HICP usado aqui é inflação anual em frequência mensal;
# MAGIC - o câmbio é BRL por EUR, não uma taxa de juros;
# MAGIC - o indicador World Bank `FR.INR.RISK` é um proxy anual de prêmio de risco sobre empréstimos, não um spread soberano puro.
# MAGIC
# MAGIC A Silver deverá respeitar frequência, unidade e data de referência antes de comparar qualquer valor.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Chamada com retry
# MAGIC
# MAGIC `429` e `5xx` recebem backoff exponencial. `400` e demais `4xx` falham imediatamente porque repetir o mesmo pedido não corrige seus parâmetros.

# COMMAND ----------


def chamar(url, params, tentativas=5):
    ultima_resposta = None

    for tentativa in range(tentativas):
        resposta = requests.get(url, params=params, timeout=90)
        ultima_resposta = resposta

        if resposta.status_code == 429 or resposta.status_code >= 500:
            espera = 2 ** tentativa
            print(
                f"  {resposta.status_code} em {resposta.url}; "
                f"nova tentativa em {espera}s"
            )
            time.sleep(espera)
            continue

        resposta.raise_for_status()
        return resposta

    ultima_resposta.raise_for_status()
    raise RuntimeError("tentativas esgotadas sem resposta válida")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Janelas determinísticas da API
# MAGIC
# MAGIC Fontes diárias ou mensais são consultadas por mês. O indicador de risco do World Bank é anual e recebe uma única janela para o ano selecionado.
# MAGIC
# MAGIC Os arquivos sempre dependem somente da fonte, do ano e da janela:
# MAGIC
# MAGIC ```text
# MAGIC landing/selic_bcb/ano=2025/mes=07.json
# MAGIC landing/risco_brasil_alemanha_worldbank/ano=2025/ano.json
# MAGIC ```

# COMMAND ----------


def ultimo_dia_do_mes(ano, mes):
    if mes == 12:
        return date(ano, 12, 31)
    proximo = date(ano, mes + 1, 1)
    return date.fromordinal(proximo.toordinal() - 1)


def janela_mensal(ano, mes):
    inicio = date(ano, mes, 1)
    fim = ultimo_dia_do_mes(ano, mes)
    return inicio, fim


def parametros_da_janela(tipo, inicio, fim):
    if tipo == "bcb_sgs":
        return {
            "formato": "json",
            "dataInicial": inicio.strftime("%d/%m/%Y"),
            "dataFinal": fim.strftime("%d/%m/%Y"),
        }

    if tipo == "ecb_sdmx":
        return {
            "startPeriod": inicio.isoformat(),
            "endPeriod": fim.isoformat(),
            "format": "jsondata",
        }

    if tipo == "eurostat_hicp":
        periodo = inicio.strftime("%Y-%m")
        return {
            "geo": "EA20",
            "coicop": "CP00",
            "unit": "RCH_A",
            "sinceTimePeriod": periodo,
            "untilTimePeriod": periodo,
            "lang": "en",
        }

    raise ValueError(f"tipo sem janela mensal: {tipo}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Validações específicas do payload
# MAGIC
# MAGIC Cada resposta é conferida antes de chegar à landing. A conferência não transforma o corpo; ela apenas impede que uma resposta claramente inválida seja arquivada como se fosse dado confiável.

# COMMAND ----------


def validar_bcb(payload, inicio, fim):
    if not isinstance(payload, list):
        raise ValueError("resposta BCB não é uma lista JSON")

    datas = []
    for indice, registro in enumerate(payload):
        if not isinstance(registro, dict) or "data" not in registro or "valor" not in registro:
            raise ValueError(f"registro BCB inválido na posição {indice}")

        try:
            data_registro = datetime.strptime(registro["data"], "%d/%m/%Y").date()
        except (TypeError, ValueError) as erro:
            raise ValueError(f"data BCB inválida: {registro.get('data')!r}") from erro

        if not inicio <= data_registro <= fim:
            raise ValueError(f"data BCB fora da janela: {data_registro}")
        if registro["valor"] in (None, ""):
            raise ValueError(f"valor BCB vazio na posição {indice}")

        try:
            float(str(registro["valor"]).replace(",", "."))
        except ValueError as erro:
            raise ValueError(f"valor BCB não numérico: {registro['valor']!r}") from erro
        datas.append(data_registro)

    if len(datas) != len(set(datas)):
        raise ValueError("BCB retornou datas duplicadas na mesma janela")


def validar_ecb(payload):
    if not isinstance(payload, dict):
        raise ValueError("resposta ECB não é um objeto JSON")
    if not payload.get("dataSets"):
        raise ValueError("resposta ECB sem dataSets")
    if not payload.get("structure"):
        raise ValueError("resposta ECB sem structure")


def validar_eurostat(payload):
    if not isinstance(payload, dict):
        raise ValueError("resposta Eurostat não é um objeto JSON")
    if "value" not in payload or "id" not in payload or "size" not in payload:
        raise ValueError("resposta Eurostat sem value/id/size")


def validar_worldbank(payload):
    if not isinstance(payload, list) or len(payload) != 2:
        raise ValueError("resposta World Bank não possui envelope de duas posições")
    if not isinstance(payload[0], dict) or not isinstance(payload[1], list):
        raise ValueError("estrutura World Bank inválida")
    for registro in payload[1]:
        if "countryiso3code" not in registro or "date" not in registro or "value" not in registro:
            raise ValueError("registro World Bank sem país, ano ou valor")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Extração: API → landing
# MAGIC
# MAGIC A resposta original é gravada com `response.content`. A Bronze poderá ser reconstruída sem consultar novamente a fonte.

# COMMAND ----------


def gravar_resposta(resposta, caminho):
    os.makedirs(os.path.dirname(caminho), exist_ok=True)
    with open(caminho, "wb") as arquivo:
        arquivo.write(resposta.content)


def extrair_mes(ano, mes):
    inicio, fim = janela_mensal(ano, mes)
    params = parametros_da_janela(CFG["tipo"], inicio, fim)
    resposta = chamar(CFG["api"], params)
    payload = resposta.json()

    if CFG["tipo"] == "bcb_sgs":
        validar_bcb(payload, inicio, fim)
    elif CFG["tipo"] == "ecb_sdmx":
        validar_ecb(payload)
    elif CFG["tipo"] == "eurostat_hicp":
        validar_eurostat(payload)

    destino = f"{LANDING}/mes={mes:02d}.json"
    gravar_resposta(resposta, destino)
    return destino


def extrair_risco_anual(ano):
    params = {
        "date": f"{ano}:{ano}",
        "format": "json",
        "per_page": "100",
    }
    resposta = chamar(CFG["api"], params)
    payload = resposta.json()
    validar_worldbank(payload)

    destino = f"{LANDING}/periodo=ano.json"
    gravar_resposta(resposta, destino)
    return destino


def extrair_ano(ano):
    if CFG["tipo"] == "worldbank_risk":
        destino = extrair_risco_anual(ano)
        print(f"✓ {ano}  {destino}")
        return

    falhas = []
    for mes in range(1, 13):
        try:
            destino = extrair_mes(ano, mes)
            print(f"✓ {ano}-{mes:02d}  {destino}")
        except Exception as erro:
            falhas.append((f"{ano}-{mes:02d}", str(erro)))
            print(f"✗ {ano}-{mes:02d}  {erro}")
        time.sleep(1)

    if falhas:
        raise Exception(f"{len(falhas)} janela(s) falharam: {falhas}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Executar ou reutilizar a landing
# MAGIC
# MAGIC Use `extrair=sim` na primeira carga. Use `extrair=nao` quando a landing já estiver pronta ou quando quiser testar somente o Auto Loader.

# COMMAND ----------

if EXTRAIR:
    extrair_ano(ANO)
else:
    print("extrair=nao: nenhuma chamada externa será feita")

arquivos = dbutils.fs.ls(f"{LANDING}/")
print(f"arquivos na landing: {len(arquivos)}")
for arquivo in arquivos:
    print(f"{arquivo.name:<24} {arquivo.size / 1e3:>8.1f} KB")

esperados = 1 if CFG["tipo"] == "worldbank_risk" else 12
if len(arquivos) != esperados:
    raise ValueError(
        f"landing incompleta para {FONTE}: esperados {esperados}, encontrados {len(arquivos)}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · Carga: landing → Bronze com Auto Loader
# MAGIC
# MAGIC A tabela é específica da fonte, e o checkpoint também. Uma execução para `selic_bcb` nunca reutiliza a memória de `juros_euro_ecb`.
# MAGIC
# MAGIC Para fontes BCB, cada arquivo mensal contém uma lista de observações. Para ECB e Eurostat, cada arquivo mantém o objeto JSON retornado pela API. O World Bank devolve um envelope com metadados e uma lista de registros em tipos diferentes; por isso ele entra como texto bruto completo na Bronze e será parseado na Silver. Essa diferença pertence à Bronze; a Silver fará a normalização por fonte.

# COMMAND ----------

# DBTITLE 1,8 · Carga: landing → Bronze com Auto Loader
antes = spark.table(TABELA).count() if spark.catalog.tableExists(TABELA) else 0

formato_bronze = CFG.get("formato_bronze", "json")
leitura = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", formato_bronze)
    .option("cloudFiles.schemaLocation", SCHEMA_LOCATION)
)

if formato_bronze == "json":
    leitura = (
        leitura
        .option("multiLine", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("rescuedDataColumn", "_rescued_data")
    )
else:
    # O World Bank devolve [metadados, registros], um array JSON com
    # elementos de tipos diferentes. Texto preserva o payload completo
    # para a Silver sem impor um schema incorreto na Bronze.
    leitura = leitura.option("wholetext", "true")

entrada = leitura.load(f"{LANDING}/")

# Mês do nome do arquivo. Fonte anual (periodo=ano.json) não casa: devolve "".
mes_arquivo = F.regexp_extract("_metadata.file_path", r"mes=(\d{2})\.json", 1)

bronze = (
    entrada
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_fonte", F.lit(FONTE))
    .withColumn("_ano_parametro", F.lit(ANO).cast("INT"))
    .withColumn("_mes_parametro", F.when(mes_arquivo != "", mes_arquivo).cast("INT"))
    .drop("_metadata")
)

consulta = (
    bronze.writeStream
    .format("delta")
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(TABELA)
)

consulta.awaitTermination()

depois = spark.table(TABELA).count()
print(TABELA)
print(f"  linhas antes:       {antes:,}".replace(",", "."))
print(f"  linhas nesta carga: {depois - antes:,}".replace(",", "."))
print(f"  total na tabela:    {depois:,}".replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9 · Conferências dinâmicas
# MAGIC
# MAGIC Todas as consultas usam a tabela derivada do widget `fonte`.

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT _fonte, _ano_parametro, _mes_parametro, _source_file, _ingested_at
        FROM {TABELA}
        ORDER BY _source_file
        LIMIT 20
    """)
)

# COMMAND ----------

display(spark.sql(f"DESCRIBE {TABELA}"))

# COMMAND ----------

display(
    spark.sql(f"DESCRIBE HISTORY {TABELA}").select(
        "version",
        "timestamp",
        "operation",
        F.col("operationMetrics")["numOutputRows"].alias("linhas_gravadas"),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10 · Regra de comparação para a Silver/Gold
# MAGIC
# MAGIC A comparação não deve usar os valores nominais brutos diretamente.
# MAGIC
# MAGIC Uma implementação inicial, com as limitações documentadas, pode seguir estas regras:
# MAGIC
# MAGIC 1. **Taxa real brasileira:** alinhar a Selic à frequência mensal e comparar com o IPCA acumulado em 12 meses. Para uma taxa efetiva anualizada, usar uma fórmula composta, não apenas subtrair percentuais de frequências diferentes.
# MAGIC 2. **Taxa real europeia:** alinhar o ECB Deposit Facility Rate à inflação HICP anualizada da área do euro.
# MAGIC 3. **Moeda:** não converter uma taxa de juros percentual multiplicando por EUR/BRL. Para medir o retorno de um investidor, calcular a evolução de um investimento e incorporar a variação do câmbio EUR/BRL na série de retorno.
# MAGIC 4. **Risco:** usar `FR.INR.RISK` como proxy de risco de crédito sobre empréstimos, mantendo-o separado da taxa real. O indicador não deve ser apresentado como spread soberano perfeito. Se o estudo precisar de risco soberano, a Gold deverá trocar o proxy por uma série de spread soberano documentada.
# MAGIC 5. **Comparação:** publicar lado a lado taxa nominal, inflação, taxa real, retorno convertido e proxy de risco, com unidade, frequência, fonte e data de atualização.
# MAGIC
# MAGIC Essas transformações pertencem à Silver/Gold. A Bronze permanece fiel às fontes para permitir auditoria e reprocessamento.