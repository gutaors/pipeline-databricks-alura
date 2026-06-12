# Databricks notebook source
# MAGIC %pip install prophet

# COMMAND ----------

#Depois execute:

from prophet import Prophet

print("Prophet instalado com sucesso!")

# COMMAND ----------

Célula 1 — Imports e configuração
from datetime import datetime
import pandas as pd
from prophet import Prophet

TABELA_DATASET = "workspace.default.prophet_dataset"
TABELA_FORECAST = "workspace.default.prophet_forecast_close"

HORIZONTE = 30  # 30 pregões

print("Dataset:", TABELA_DATASET)
print("Forecast:", TABELA_FORECAST)
print("Horizonte:", HORIZONTE)
🔍 Célula 2 — Validar dataset
if not spark.catalog.tableExists(TABELA_DATASET):
    raise Exception(f"Tabela {TABELA_DATASET} não existe.")

print("Dataset encontrado.")
📥 Célula 3 — Ler dados
df = spark.table(TABELA_DATASET)

display(df)
📌 Célula 4 — Listar tickers
tickers = [r["ticker"] for r in df.select("ticker").distinct().collect()]

print("Tickers:", tickers)
📊 Célula 5 — Função de previsão
def prever_ticker(ticker, df):

    print(f"\n=== {ticker} ===")

    dados = (
        df
        .filter(df.ticker == ticker)
        .select("ds", "y")
        .orderBy("ds")
        .toPandas()
    )

    dados["ds"] = pd.to_datetime(dados["ds"])

    if len(dados) < 30:
        print("Poucos dados para treinar.")
        return None

    # -----------------------
    # Train Prophet
    # -----------------------
    modelo = Prophet(daily_seasonality=True)
    modelo.fit(dados)

    # -----------------------
    # Future dataframe
    # -----------------------
    future = modelo.make_future_dataframe(
        periods=HORIZONTE,
        freq="B"  # dias úteis (sem feriados)
    )

    forecast = modelo.predict(future)

    # -----------------------
    # Filtrar apenas futuro
    # -----------------------
    forecast = forecast.tail(HORIZONTE)

    resultado = forecast[[
        "ds",
        "yhat",
        "yhat_lower",
        "yhat_upper"
    ]]

    resultado["ticker"] = ticker

    return resultado
🚀 Célula 6 — Executar para todos os tickers
resultados = []

for ticker in tickers:

    res = prever_ticker(ticker, df)

    if res is not None:
        resultados.append(res)

if len(resultados) == 0:
    raise Exception("Nenhuma previsão gerada.")
🧩 Célula 7 — Consolidar resultados
forecast_pd = pd.concat(resultados, ignore_index=True)

forecast_pd["ds"] = pd.to_datetime(forecast_pd["ds"])

display(forecast_pd)
⚙️ Célula 8 — Converter para Spark
forecast_spark = spark.createDataFrame(forecast_pd)

display(forecast_spark)
💾 Célula 9 — Gravar tabela Delta
(
    forecast_spark.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TABELA_FORECAST)
)

print("Forecast salvo com sucesso.")
📈 Célula 10 — Resumo final
final_df = spark.table(TABELA_FORECAST)

print("\n===== RESUMO =====")
print("Tabela:", TABELA_FORECAST)
print("Linhas:", final_df.count())
print("Tickers:", final_df.select("ticker").distinct().count())
print("Última data:", final_df.agg({"ds": "max"}).collect()[0][0])

print("Execução finalizada em:", datetime.now())
📊 Resultado final

Você terá:

workspace.default.prophet_forecast_close

Com:

ticker	ds	yhat	yhat_lower	yhat_upper
PETR4.SA	2026-06-12	36.10	34.80	37.40
PETR4.SA	2026-06-13	36.25	34.90	37.60

# COMMAND ----------

Célula 1 — Imports e configuração
from datetime import datetime
import pandas as pd
from prophet import Prophet

TABELA_DATASET = "workspace.default.prophet_dataset"
TABELA_FORECAST = "workspace.default.prophet_forecast_close"

HORIZONTE = 30  # 30 pregões

print("Dataset:", TABELA_DATASET)
print("Forecast:", TABELA_FORECAST)
print("Horizonte:", HORIZONTE)
🔍 Célula 2 — Validar dataset
if not spark.catalog.tableExists(TABELA_DATASET):
    raise Exception(f"Tabela {TABELA_DATASET} não existe.")

print("Dataset encontrado.")
📥 Célula 3 — Ler dados
df = spark.table(TABELA_DATASET)

display(df)
📌 Célula 4 — Listar tickers
tickers = [r["ticker"] for r in df.select("ticker").distinct().collect()]

print("Tickers:", tickers)
📊 Célula 5 — Função de previsão
def prever_ticker(ticker, df):

    print(f"\n=== {ticker} ===")

    dados = (
        df
        .filter(df.ticker == ticker)
        .select("ds", "y")
        .orderBy("ds")
        .toPandas()
    )

    dados["ds"] = pd.to_datetime(dados["ds"])

    if len(dados) < 30:
        print("Poucos dados para treinar.")
        return None

    # -----------------------
    # Train Prophet
    # -----------------------
    modelo = Prophet(daily_seasonality=True)
    modelo.fit(dados)

    # -----------------------
    # Future dataframe
    # -----------------------
    future = modelo.make_future_dataframe(
        periods=HORIZONTE,
        freq="B"  # dias úteis (sem feriados)
    )

    forecast = modelo.predict(future)

    # -----------------------
    # Filtrar apenas futuro
    # -----------------------
    forecast = forecast.tail(HORIZONTE)

    resultado = forecast[[
        "ds",
        "yhat",
        "yhat_lower",
        "yhat_upper"
    ]]

    resultado["ticker"] = ticker

    return resultado
🚀 Célula 6 — Executar para todos os tickers
resultados = []

for ticker in tickers:

    res = prever_ticker(ticker, df)

    if res is not None:
        resultados.append(res)

if len(resultados) == 0:
    raise Exception("Nenhuma previsão gerada.")
🧩 Célula 7 — Consolidar resultados
forecast_pd = pd.concat(resultados, ignore_index=True)

forecast_pd["ds"] = pd.to_datetime(forecast_pd["ds"])

display(forecast_pd)
⚙️ Célula 8 — Converter para Spark
forecast_spark = spark.createDataFrame(forecast_pd)

display(forecast_spark)
💾 Célula 9 — Gravar tabela Delta
(
    forecast_spark.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TABELA_FORECAST)
)

print("Forecast salvo com sucesso.")
📈 Célula 10 — Resumo final
final_df = spark.table(TABELA_FORECAST)

print("\n===== RESUMO =====")
print("Tabela:", TABELA_FORECAST)
print("Linhas:", final_df.count())
print("Tickers:", final_df.select("ticker").distinct().count())
print("Última data:", final_df.agg({"ds": "max"}).collect()[0][0])

print("Execução finalizada em:", datetime.now())
📊 Resultado final

Você terá:

workspace.default.prophet_forecast_close

Com:

ticker	ds	yhat	yhat_lower	yhat_upper
PETR4.SA	2026-06-12	36.10	34.80	37.40
PETR4.SA	2026-06-13	36.25	34.90	37.60
