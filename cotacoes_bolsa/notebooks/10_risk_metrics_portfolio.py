# Databricks notebook source
10_risk_metrics_portfolio

Objetivo: calcular métricas de risco e performance para cada ativo e para a carteira.

Aqui você sai de “estratégia funcionando” e entra em:

📊 avaliação profissional de performance

🧠 O que vamos calcular

Para cada ticker:

Retorno anualizado
Volatilidade anualizada
Sharpe Ratio (simples)
Drawdown máximo
Retorno acumulado
📦 10_risk_metrics_portfolio
📌 Célula 1 — Configuração
GOLD = "workspace.default.gold_cotacoes"

print("Gold:", GOLD)
📌 Célula 2 — Carregar dados
import pandas as pd
import numpy as np

df = spark.table(GOLD).toPandas()

df["data_pregao"] = pd.to_datetime(df["data_pregao"])
df = df.sort_values(["ticker", "data_pregao"])
📌 Célula 3 — Retorno diário
df["retorno"] = df.groupby("ticker")["close"].pct_change()
📌 Célula 4 — Funções auxiliares
def sharpe(r):
    return np.sqrt(252) * r.mean() / r.std()

def max_drawdown(cum):
    peak = cum.cummax()
    dd = cum / peak - 1
    return dd.min()
📌 Célula 5 — Métricas por ticker
resultados = []

for ticker, grupo in df.groupby("ticker"):

    grupo = grupo.dropna(subset=["retorno"])

    if len(grupo) == 0:
        continue

    retorno_acumulado = (1 + grupo["retorno"]).prod() - 1

    volatilidade = grupo["retorno"].std() * np.sqrt(252)

    sharpe_ratio = sharpe(grupo["retorno"])

    cum = (1 + grupo["retorno"]).cumprod()

    drawdown = max_drawdown(cum)

    resultados.append({
        "ticker": ticker,
        "retorno_acumulado": retorno_acumulado,
        "volatilidade": volatilidade,
        "sharpe": sharpe_ratio,
        "max_drawdown": drawdown
    })
📌 Célula 6 — Resultado final
metrics_df = pd.DataFrame(resultados)

display(metrics_df.sort_values("sharpe", ascending=False))
📌 Célula 7 — Carteira simples (opcional)
portfolio_return = df.groupby("data_pregao")["retorno"].mean()

portfolio_cum = (1 + portfolio_return.fillna(0)).cumprod()

print("Retorno carteira:", portfolio_cum.iloc[-1] - 1)
📊 O que você tem agora

Você construiu um sistema completo:

Dados (Bronze → Silver → Gold)

# COMMAND ----------

10_risk_metrics_portfolio

Objetivo: calcular métricas de risco e performance para cada ativo e para a carteira.

Aqui você sai de “estratégia funcionando” e entra em:

📊 avaliação profissional de performance

🧠 O que vamos calcular

Para cada ticker:

Retorno anualizado
Volatilidade anualizada
Sharpe Ratio (simples)
Drawdown máximo
Retorno acumulado
📦 10_risk_metrics_portfolio
📌 Célula 1 — Configuração
GOLD = "workspace.default.gold_cotacoes"

print("Gold:", GOLD)
📌 Célula 2 — Carregar dados
import pandas as pd
import numpy as np

df = spark.table(GOLD).toPandas()

df["data_pregao"] = pd.to_datetime(df["data_pregao"])
df = df.sort_values(["ticker", "data_pregao"])
📌 Célula 3 — Retorno diário
df["retorno"] = df.groupby("ticker")["close"].pct_change()
📌 Célula 4 — Funções auxiliares
def sharpe(r):
    return np.sqrt(252) * r.mean() / r.std()

def max_drawdown(cum):
    peak = cum.cummax()
    dd = cum / peak - 1
    return dd.min()
📌 Célula 5 — Métricas por ticker
resultados = []

for ticker, grupo in df.groupby("ticker"):

    grupo = grupo.dropna(subset=["retorno"])

    if len(grupo) == 0:
        continue

    retorno_acumulado = (1 + grupo["retorno"]).prod() - 1

    volatilidade = grupo["retorno"].std() * np.sqrt(252)

    sharpe_ratio = sharpe(grupo["retorno"])

    cum = (1 + grupo["retorno"]).cumprod()

    drawdown = max_drawdown(cum)

    resultados.append({
        "ticker": ticker,
        "retorno_acumulado": retorno_acumulado,
        "volatilidade": volatilidade,
        "sharpe": sharpe_ratio,
        "max_drawdown": drawdown
    })
📌 Célula 6 — Resultado final
metrics_df = pd.DataFrame(resultados)

display(metrics_df.sort_values("sharpe", ascending=False))
📌 Célula 7 — Carteira simples (opcional)
portfolio_return = df.groupby("data_pregao")["retorno"].mean()

portfolio_cum = (1 + portfolio_return.fillna(0)).cumprod()

print("Retorno carteira:", portfolio_cum.iloc[-1] - 1)
📊 O que você tem agora

Você construiu um sistema completo:

Dados (Bronze → Silver → Gold)
