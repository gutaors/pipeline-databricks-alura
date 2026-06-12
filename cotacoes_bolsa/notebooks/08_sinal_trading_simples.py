# Databricks notebook source
08_sinal_trading_simples

# COMMAND ----------

Ideia central

Vamos usar:

Gold (indicadores técnicos)
Forecast (Prophet)

Para criar uma regra simples:

Se tendência + forecast positivo → BUY
Se neutro → HOLD
Se negativo → SELL
📊 Regras do modelo de sinal
Indicadores usados
mm20 vs mm50 (tendência)
retorno_d1
forecast (yhat vs último close)
📌 Regra final
BUY:
- mm20 > mm50
- forecast > último preço

SELL:
- mm20 < mm50
- forecast < último preço

HOLD:
- resto
📦 08_sinal_trading_simples
📌 Célula 1 — Configuração
GOLD = "workspace.default.gold_cotacoes"
FORECAST = "workspace.default.prophet_forecast_close"

print("Gold:", GOLD)
print("Forecast:", FORECAST)
📌 Célula 2 — Carregar dados
gold = spark.table(GOLD).toPandas()
forecast = spark.table(FORECAST).toPandas()
📌 Célula 3 — Preparação
gold["data_pregao"] = pd.to_datetime(gold["data_pregao"])
forecast["ds"] = pd.to_datetime(forecast["ds"])
📌 Célula 4 — Último valor da Gold
ultimos = gold.sort_values("data_pregao").groupby("ticker").tail(1)

ultimos = ultimos[[
    "ticker",
    "close",
    "mm20",
    "mm50",
    "retorno_d1"
]]

ultimos = ultimos.rename(columns={"close": "ultimo_close"})
📌 Célula 5 — Último forecast
futuro = forecast.sort_values("ds").groupby("ticker").tail(1)

futuro = futuro[[
    "ticker",
    "yhat"
]].rename(columns={"yhat": "previsao"})
📌 Célula 6 — Unir tudo
df = ultimos.merge(futuro, on="ticker", how="inner")
📌 Célula 7 — Criar sinal
def gerar_sinal(row):

    if (row["mm20"] > row["mm50"]) and (row["previsao"] > row["ultimo_close"]):
        return "BUY"

    elif (row["mm20"] < row["mm50"]) and (row["previsao"] < row["ultimo_close"]):
        return "SELL"

    else:
        return "HOLD"


df["sinal"] = df.apply(gerar_sinal, axis=1)
📌 Célula 8 — Score simples
df["score"] = (
    (df["previsao"] - df["ultimo_close"]) / df["ultimo_close"]
)
📌 Célula 9 — Resultado final
display(df.sort_values("score", ascending=False))
📊 Resultado final

Você terá algo assim:

ticker	ultimo_close	previsao	sinal	score
VALE3.SA	58.2	60.1	BUY	0.032
PETR4.SA	35.7	35.2	SELL	-0.014
🧠 O que você acabou de construir

Agora seu sistema virou:

Data pipeline
→ Forecast
→ Análise técnica
→ Sistema de sinais automático

# COMMAND ----------

Ideia central

Vamos usar:

Gold (indicadores técnicos)
Forecast (Prophet)

Para criar uma regra simples:

Se tendência + forecast positivo → BUY
Se neutro → HOLD
Se negativo → SELL
📊 Regras do modelo de sinal
Indicadores usados
mm20 vs mm50 (tendência)
retorno_d1
forecast (yhat vs último close)
📌 Regra final
BUY:
- mm20 > mm50
- forecast > último preço

SELL:
- mm20 < mm50
- forecast < último preço

HOLD:
- resto
📦 08_sinal_trading_simples
📌 Célula 1 — Configuração
GOLD = "workspace.default.gold_cotacoes"
FORECAST = "workspace.default.prophet_forecast_close"

print("Gold:", GOLD)
print("Forecast:", FORECAST)
📌 Célula 2 — Carregar dados
gold = spark.table(GOLD).toPandas()
forecast = spark.table(FORECAST).toPandas()
📌 Célula 3 — Preparação
gold["data_pregao"] = pd.to_datetime(gold["data_pregao"])
forecast["ds"] = pd.to_datetime(forecast["ds"])
📌 Célula 4 — Último valor da Gold
ultimos = gold.sort_values("data_pregao").groupby("ticker").tail(1)

ultimos = ultimos[[
    "ticker",
    "close",
    "mm20",
    "mm50",
    "retorno_d1"
]]

ultimos = ultimos.rename(columns={"close": "ultimo_close"})
📌 Célula 5 — Último forecast
futuro = forecast.sort_values("ds").groupby("ticker").tail(1)

futuro = futuro[[
    "ticker",
    "yhat"
]].rename(columns={"yhat": "previsao"})
📌 Célula 6 — Unir tudo
df = ultimos.merge(futuro, on="ticker", how="inner")
📌 Célula 7 — Criar sinal
def gerar_sinal(row):

    if (row["mm20"] > row["mm50"]) and (row["previsao"] > row["ultimo_close"]):
        return "BUY"

    elif (row["mm20"] < row["mm50"]) and (row["previsao"] < row["ultimo_close"]):
        return "SELL"

    else:
        return "HOLD"


df["sinal"] = df.apply(gerar_sinal, axis=1)
📌 Célula 8 — Score simples
df["score"] = (
    (df["previsao"] - df["ultimo_close"]) / df["ultimo_close"]
)
📌 Célula 9 — Resultado final
display(df.sort_values("score", ascending=False))
📊 Resultado final

Você terá algo assim:

ticker	ultimo_close	previsao	sinal	score
VALE3.SA	58.2	60.1	BUY	0.032
PETR4.SA	35.7	35.2	SELL	-0.014
🧠 O que você acabou de construir

Agora seu sistema virou:

Data pipeline
→ Forecast
→ Análise técnica
→ Sistema de sinais automático
