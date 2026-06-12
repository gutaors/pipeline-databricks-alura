# Databricks notebook source
# MAGIC %md
# MAGIC Célula 1 — Instalar dependências

# COMMAND ----------

# MAGIC %pip install yfinance

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 2 — Imports e configurações
# MAGIC

# COMMAND ----------

from datetime import datetime, timedelta 
import pandas as pd 

import yfinance as yf 
TABELA_BRONZE = "workspace.default.bronze_cotacoes" 

# Histórico inicial para a primeira carga 
DATA_INICIAL_HISTORICO = "2015-01-01" 
# Caminho do CSV de tickers 
ARQUIVO_TICKERS = "/Workspace/Repos/Alura/databricks-alura/cotacoes_bolsa/arquivos/tickers.csv" 
print("Configurações carregadas.") 

print("Tabela Bronze:", TABELA_BRONZE) 

print("Data inicial histórica:", DATA_INICIAL_HISTORICO)

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 3 — Ler os tickers
# MAGIC

# COMMAND ----------

tickers_df = ( 
              spark.read 
                .option("header", True) 
                .csv(ARQUIVO_TICKERS) 
            )

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 4 — Validar e preparar os tickers

# COMMAND ----------

from pyspark.sql.functions import trim, upper, col

if "ticker" not in tickers_df.columns:
    raise Exception("O arquivo deve conter a coluna 'ticker'.")

tickers_df = (
    tickers_df
    .withColumn("ticker", upper(trim(col("ticker"))))
    .dropDuplicates(["ticker"])
)

quantidade = tickers_df.count()

if quantidade == 0:
    raise Exception("Nenhum ticker encontrado.")

TICKERS = [row["ticker"] for row in tickers_df.collect()]

print(f"{quantidade} tickers carregados:")
for ticker in TICKERS:
    print("-", ticker)

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 5 — Descobrir se a Bronze já existe

# COMMAND ----------

bronze_existe = spark.catalog.tableExists(TABELA_BRONZE) 
print("Tabela Bronze existe?", bronze_existe)

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 6 — Definir a data inicial da coleta

# COMMAND ----------

if bronze_existe:
    ultima_data = (
        spark.sql(
            f"""
            SELECT MAX(data_pregao) AS ultima_data
            FROM {TABELA_BRONZE}
            """
        )
        .collect()[0]["ultima_data"]
    )
    
    if ultima_data is None:
        data_inicio = DATA_INICIAL_HISTORICO
    else:
        data_inicio = (
            ultima_data + timedelta(days=1)
        ).strftime("%Y-%m-%d")
else:
    data_inicio = DATA_INICIAL_HISTORICO

print("Data inicial da coleta:", data_inicio)

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 7 — Coletar as cotações

# COMMAND ----------

dados = []

for ticker in TICKERS:
    print(f"\nBaixando {ticker}...")
    
    try:
        df = yf.download(
            ticker,
            start=data_inicio,
            progress=False,
            auto_adjust=False
        )
        
        if df.empty:
            print("Nenhum dado novo encontrado.")
            continue
        
        df = df.reset_index()
        df["ticker"] = ticker
        df["data_carga"] = datetime.now()
        dados.append(df)
        
        print(f"{len(df)} linhas coletadas.")
        
    except Exception as e:
        print(f"Erro ao coletar {ticker}: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 8 — Encerrar caso não haja dados novos

# COMMAND ----------

if len(dados) == 0: 
    print("Nenhum dado novo para carregar.") 
    raise Exception("Fim da execução.")

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 9 — Consolidar os dados

# COMMAND ----------

cotacoes_pd = pd.concat(
    dados,
    ignore_index=True
)

print("Total de linhas coletadas:", len(cotacoes_pd))
display(cotacoes_pd.head())

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 10 — Padronizar colunas

# COMMAND ----------

# DBTITLE 1,Cell 20
# Stack the MultiIndex columns to long format
if isinstance(cotacoes_pd.columns, pd.MultiIndex):
    # Separate columns that have ticker in level 1 from those that don't
    ticker_cols = [col for col in cotacoes_pd.columns if col[1] != '']
    fixed_cols = [col for col in cotacoes_pd.columns if col[1] == '']
    
    # Reshape: stack ticker-specific columns
    stacked = cotacoes_pd[ticker_cols].stack(level=1)
    stacked.index.names = ['row_idx', 'ticker_from_columns']
    stacked = stacked.reset_index()
    
    # Merge with fixed columns by matching the original row index
    fixed_df = cotacoes_pd[fixed_cols].copy()
    fixed_df.columns = [col[0] for col in fixed_df.columns]  # Flatten column names
    fixed_df['row_idx'] = fixed_df.index
    
    # Merge
    cotacoes_pd = stacked.merge(fixed_df, on='row_idx', how='left')
    
    # Use ticker from columns (the actual data ticker)
    cotacoes_pd["ticker"] = cotacoes_pd["ticker_from_columns"]
    cotacoes_pd = cotacoes_pd.drop(columns=["ticker_from_columns", "row_idx"], errors="ignore")
    
    # Drop rows where price data is missing (these are from the empty ticker columns)
    cotacoes_pd = cotacoes_pd.dropna(subset=["Adj Close", "Close"])

# Rename to standardized names
cotacoes_pd = cotacoes_pd.rename(columns={
    "Date": "data_pregao",
    "Open": "open",
    "High": "high",
    "Low": "low",
    "Close": "close",
    "Adj Close": "adj_close",
    "Volume": "volume"
})

cotacoes_pd = cotacoes_pd[
    [
        "ticker",
        "data_pregao",
        "open",
        "high",
        "low",
        "close",
        "adj_close",
        "volume",
        "data_carga"
    ]
]

display(cotacoes_pd.head())

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 11 — Converter para Spark

# COMMAND ----------

cotacoes_spark = spark.createDataFrame(
    cotacoes_pd
)

display(cotacoes_spark)

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 12 — Gravar na Bronze

# COMMAND ----------

if bronze_existe:
    modo = "append"
else:
    modo = "overwrite"

cotacoes_spark.write \
    .format("delta") \
    .mode(modo) \
    .saveAsTable(TABELA_BRONZE)

print("Dados gravados com sucesso.")

# COMMAND ----------

# MAGIC %md
# MAGIC Célula 13 — Resumo final

# COMMAND ----------

total_bronze = (
    spark.sql(
        f"""
        SELECT COUNT(*) AS total
        FROM {TABELA_BRONZE}
        """
    )
    .collect()[0]["total"]
)

print("\n===== RESUMO =====")
print("Tabela:", TABELA_BRONZE)
print("Tickers processados:", len(TICKERS))
print("Linhas inseridas:", len(cotacoes_pd))
print("Total na Bronze:", total_bronze)
print(
    "Execução concluída em:",
    datetime.now().strftime("%Y-%m-%d %H:%M:%S")
)

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------


