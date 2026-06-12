# Databricks notebook source
# MAGIC %md
# MAGIC Este notebook terá apenas a responsabilidade de:
# MAGIC
# MAGIC definir configurações;
# MAGIC localizar o arquivo de tickers;
# MAGIC ler os tickers;
# MAGIC validar os dados;
# MAGIC preparar a lista para a coleta;
# MAGIC registrar informações da execução.
# MAGIC
# MAGIC A busca das cotações ficará para o Notebook 02.

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC Célula 1 — ConfiguraçõesCélula 1 — Configurações

# COMMAND ----------

# ==========================================
# CONFIGURAÇÕES DO PROJETO
# ==========================================

from datetime import datetime

# Nome das tabelas
TABELA_BRONZE = "bronze_cotacoes"
TABELA_SILVER = "silver_cotacoes"
TABELA_GOLD = "gold_cotacoes"

# Histórico inicial desejado
DATA_INICIAL = "2015-01-01"

# Caminho do arquivo de tickers
ARQUIVO_TICKERS = "/Workspace/Repos/Alura/databricks-alura/cotacoes_bolsa/arquivos/tickers.csv"

print("Configurações carregadas.")

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 2 — Informações da execução

# COMMAND ----------

# ==========================================
# METADADOS DA EXECUÇÃO
# ==========================================

DATA_EXECUCAO = datetime.now()

print(
    f"Execução iniciada em: "
    f"{DATA_EXECUCAO.strftime('%Y-%m-%d %H:%M:%S')}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 3 — Ler o arquivo de tickers

# COMMAND ----------

# ==========================================
# LEITURA DOS TICKERS
# ==========================================

tickers_df = (
    spark.read
         .option("header", True)
         .csv(ARQUIVO_TICKERS)
)

display(tickers_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 4 — Validar estrutura

# COMMAND ----------

# ==========================================
# VALIDAÇÃO
# ==========================================

if "ticker" not in tickers_df.columns:
    raise Exception(
        "O arquivo deve conter a coluna 'ticker'."
    )

print("Estrutura validada.")

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 5 — Limpeza dos tickers

# COMMAND ----------

# ==========================================
# LIMPEZA DOS DADOS
# ==========================================

from pyspark.sql.functions import trim, upper, col

tickers_df = (
    tickers_df
        .withColumn(
            "ticker",
            upper(trim(col("ticker")))
        )
        .dropDuplicates(["ticker"])
)

display(tickers_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 6 — Verificar quantidade

# COMMAND ----------

# ==========================================
# CONTAGEM
# ==========================================

quantidade = tickers_df.count()

print(f"Total de tickers: {quantidade}")

if quantidade == 0:
    raise Exception("Nenhum ticker encontrado.")

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 7 — Converter para lista Python

# COMMAND ----------

# ==========================================
# LISTA DE TICKERS
# ==========================================

TICKERS = [
    linha["ticker"]
    for linha in tickers_df.collect()
]

print("Tickers que serão processados:")

for ticker in TICKERS:
    print(f"- {ticker}")

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 8 — Resumo do notebook

# COMMAND ----------

# ==========================================
# RESUMO
# ==========================================

print("\n===== RESUMO =====")

print("Data da execução:",
      DATA_EXECUCAO.strftime("%Y-%m-%d %H:%M:%S"))

print("Tabela Bronze:",
      TABELA_BRONZE)

print("Tabela Silver:",
      TABELA_SILVER)

print("Tabela Gold:",
      TABELA_GOLD)

print("Data inicial do histórico:",
      DATA_INICIAL)

print("Quantidade de tickers:",
      len(TICKERS))

# COMMAND ----------

# MAGIC %md
# MAGIC O que verificar antes de continuar
# MAGIC
# MAGIC Depois de executar esse notebook, confirme três pontos:
# MAGIC
# MAGIC Você conseguiu fazer upload do tickers.csv para a pasta arquivos;
# MAGIC A célula de leitura (spark.read.csv) funcionou usando ../arquivos/tickers.csv;
# MAGIC A lista TICKERS apareceu corretamente.
# MAGIC
# MAGIC Se o item 2 falhar, me envie a mensagem de erro ou um print do caminho exibido no Repo. O Databricks Free Edition pode montar os arquivos dos Repos de maneira um pouco diferente, e eu ajustarei o código para o caminho correto antes de construirmos o 02_silver_tratamento_cotacoes.

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 9 — Definir a data inicial do histórico

# COMMAND ----------

# ==========================================
# PERÍODO DO HISTÓRICO
# ==========================================

DATA_INICIAL = "2015-01-01"

print("Coletando histórico desde:", DATA_INICIAL)

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 10 — Instalar e importar o yfinance

# COMMAND ----------

# MAGIC %pip install yfinance

# COMMAND ----------

import yfinance as yf
import pandas as pd

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 11 — Fazer o download das cotações

# COMMAND ----------

dados = []

for ticker in TICKERS:
    print(f"Baixando {ticker}...")

    df = yf.download(
        ticker,
        start=DATA_INICIAL,
        progress=False,
        auto_adjust=False
    )

    if len(df) == 0:
        print(f"Nenhum dado encontrado para {ticker}")
        continue

    df = df.reset_index()
    df["ticker"] = ticker

    dados.append(df)

    print(f"{len(df)} linhas coletadas.")

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 12 — Consolidar tudo

# COMMAND ----------

cotacoes_pd = pd.concat(dados, ignore_index=True)

display(cotacoes_pd.head())

# COMMAND ----------

# MAGIC %md
# MAGIC O seu Databricks Free Edition tem estas características:
# MAGIC
# MAGIC ✅ Você tem Spark.
# MAGIC
# MAGIC ✅ Você consegue criar Spark DataFrames.
# MAGIC
# MAGIC ❌ O DBFS público (dbfs:/FileStore) está desabilitado.

# COMMAND ----------

# descobrindo caminho do repo
import os

print(os.getcwd())

# COMMAND ----------

# MAGIC %md
# MAGIC os Repos do Databricks são essencialmente uma cópia do Git. Misturar código e dados pode causar problemas quando você fizer git pull, trocar de branch ou sincronizar o repositório.
# MAGIC
# MAGIC Como o DBFS público está desabilitado, o caminho mais alinhado ao Databricks moderno é usar Volumes do Unity Catalog.

# COMMAND ----------

# MAGIC %md
# MAGIC # Verificar se tenho volume disponível

# COMMAND ----------

#Verificar se tenho volume disponível
spark.sql("SHOW CATALOGS").show(truncate=False)

# COMMAND ----------

spark.sql("SHOW SCHEMAS").show(truncate=False)

# COMMAND ----------

spark.sql("SHOW VOLUMES IN main.default").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Você tem:
# MAGIC
# MAGIC Catálogos:
# MAGIC - inbound
# MAGIC - samples
# MAGIC - system
# MAGIC - workspace
# MAGIC
# MAGIC e o schema:
# MAGIC
# MAGIC default
# MAGIC information_schema
# MAGIC
# MAGIC Além disso:
# MAGIC
# MAGIC ❌ DBFS público desabilitado;
# MAGIC ❌ catálogo main;
# MAGIC ✅ Spark funcionando;
# MAGIC ✅ Repos funcionando;
# MAGIC ✅ pandas funcionando.
# MAGIC Minha recomendação definitiva
# MAGIC
# MAGIC Para um projeto de portfólio no Databricks Free Edition, eu usaria o catálogo workspace, que já existe no seu ambiente.

# COMMAND ----------

spark.sql("""
CREATE TABLE workspace.default.teste_delta (
    id INT
)
USING DELTA
""")

# COMMAND ----------

spark.sql("""
SHOW TABLES IN workspace.default
""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC # Dados os testes, a conclusão é:
# MAGIC
# MAGIC Workspace Repos
# MAGIC └── cotacoes_bolsa
# MAGIC     ├── notebooks
# MAGIC     │   ├── 00_pipeline_diario
# MAGIC     │   ├── 01_bronze_coleta_cotacoes
# MAGIC     │   ├── 02_silver_tratamento_cotacoes
# MAGIC     │   └── 03_gold_indicadores_cotacoes
# MAGIC     │
# MAGIC     ├── arquivos
# MAGIC     │   └── tickers.csv
# MAGIC     │
# MAGIC     └── dados
# MAGIC
# MAGIC As tabelas ficarão no Unity Catalog:
# MAGIC
# MAGIC workspace.default.bronze_cotacoes
# MAGIC workspace.default.silver_cotacoes
# MAGIC workspace.default.gold_cotacoes
# MAGIC E como ficará o Bronze?
# MAGIC
# MAGIC O notebook 01_bronze_coleta_cotacoes fará tudo sozinho:
# MAGIC
# MAGIC Ler tickers.csv
# MAGIC ↓
# MAGIC A bronze existe?
# MAGIC ↓
# MAGIC Não
# MAGIC ↓
# MAGIC Baixar histórico desde 2015-01-01
# MAGIC ↓
# MAGIC Criar bronze_cotacoes
# MAGIC
# MAGIC ou
# MAGIC
# MAGIC Ler tickers.csv
# MAGIC ↓
# MAGIC A bronze existe?
# MAGIC ↓
# MAGIC Sim
# MAGIC ↓
# MAGIC SELECT MAX(data_pregao)
# MAGIC ↓
# MAGIC Baixar apenas os dias novos
# MAGIC ↓
# MAGIC append na bronze_cotacoes

# COMMAND ----------

# MAGIC %md
# MAGIC Você possui:
# MAGIC
# MAGIC ✅ Spark
# MAGIC ✅ Unity Catalog (workspace.default)
# MAGIC ✅ Delta Lake
# MAGIC ✅ Managed Tables
# MAGIC ❌ DBFS público
# MAGIC ✅ Repos
# MAGIC ✅ yfinance
# MAGIC ✅ Tabelas Delta persistentes

# COMMAND ----------

# MAGIC %md
# MAGIC # BRONZE para minha realidade free edition

# COMMAND ----------

spark.sql("""
CREATE TABLE workspace.default.teste_delta (
    id INT
)
USING DELTA
""")

# COMMAND ----------


