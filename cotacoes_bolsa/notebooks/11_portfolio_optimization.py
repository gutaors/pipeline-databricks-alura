# Databricks notebook source
11_portfolio_optimization
📌 Célula 1 — Imports
import pandas as pd
import numpy as np
📌 Célula 2 — Carregar dados
df = spark.table("workspace.default.gold_cotacoes").toPandas()

df["data_pregao"] = pd.to_datetime(df["data_pregao"])
df = df.sort_values(["ticker", "data_pregao"])
📌 Célula 3 — Retorno diário
returns = df.pivot(
    index="data_pregao",
    columns="ticker",
    values="close"
).pct_change().dropna()
📌 Célula 4 — Média e covariância
mean_returns = returns.mean() * 252
cov_matrix = returns.cov() * 252
📌 Célula 5 — Simulação de carteiras
np.random.seed(42)

num_portfolios = 5000

results = []

for _ in range(num_portfolios):

    weights = np.random.random(len(mean_returns))
    weights = weights / np.sum(weights)

    portfolio_return = np.dot(weights, mean_returns)

    portfolio_vol = np.sqrt(
        np.dot(weights.T, np.dot(cov_matrix, weights))
    )

    sharpe = portfolio_return / portfolio_vol

    results.append({
        "retorno": portfolio_return,
        "volatilidade": portfolio_vol,
        "sharpe": sharpe,
        "pesos": weights
    })
📌 Célula 6 — Melhor carteira
results_df = pd.DataFrame(results)

best = results_df.sort_values("sharpe", ascending=False).iloc[0]

print("Melhor Sharpe:", best["sharpe"])
print("Retorno esperado:", best["retorno"])
print("Volatilidade:", best["volatilidade"])
📌 Célula 7 — Pesos ótimos
pesos_otimos = pd.Series(
    best["pesos"],
    index=mean_returns.index
)

print("\nPesos da carteira ótima:")
print(pesos_otimos.sort_values(ascending=False))
📌 Célula 8 — Retorno da carteira
portfolio_returns = returns.dot(pesos_otimos)

cum_portfolio = (1 + portfolio_returns).cumprod()

print("Retorno acumulado carteira:", cum_portfolio.iloc[-1] - 1)
📌 Célula 9 — Comparação simples
buy_hold = (1 + returns.mean(axis=1)).cumprod()

print("Carteira ótima:", cum_portfolio.iloc[-1] - 1)
print("Equal weight:", buy_hold.iloc[-1] - 1)
📊 O que você construiu agora

Você chegou no nível:

Forecast
→ Estratégia
→ Risco
→ Otimização de carteira
🧠 Resultado final

Isso aqui já é equivalente a:

📈 um mini fundo quantitativo completo dentro do Databricks

🚀 Último nível possível (se quiser fechar com chave de ouro)

O próximo e último notebook seria:

12_final_presentation_dashboard

onde você:

junta tudo em um painel executivo
cria ranking de ativos
mostra carteira ótima
mostra forecast
mostra sinais
mostra risco

Se quiser, posso te levar para isso e transformar esse projeto em:

🧠 portfolio final estilo hedge fund / asset manager (nível entrevista top tier)

AGORA FINALMENTE ESCREVA UM NOTEBOOK QUE FAÇA CRUZAMENTO DE MÉDIAS MÓVEIS E XGBOOST E NO FINAL MOSTRE O QUE CADA UMA DELAS RECOMENDA EM UM SUMÁRIO 

Perfeito — agora você saiu do pipeline e entrou em modelagem quantitativa comparativa de verdade.

Vamos montar um notebook que faz:

Estratégia 1: Cruzamento de Médias Móveis (baseline técnico)
Estratégia 2: XGBoost (modelo supervisionado)
Comparação final das recomendações por ativo

# COMMAND ----------

Objetivo: montar uma carteira ótima usando os ativos e maximizar retorno ajustado ao risco (Sharpe).

Aqui você entra no território de:

📊 Markowitz / Modern Portfolio Theory

🧠 Ideia

Vamos usar:

retornos diários dos ativos
covariância entre eles
otimização de pesos

E encontrar:

carteira com maior Sharpe possível
📦 11_portfolio_optimization
📌 Célula 1 — Imports
import pandas as pd
import numpy as np
📌 Célula 2 — Carregar dados
df = spark.table("workspace.default.gold_cotacoes").toPandas()

df["data_pregao"] = pd.to_datetime(df["data_pregao"])
df = df.sort_values(["ticker", "data_pregao"])
📌 Célula 3 — Retorno diário
returns = df.pivot(
    index="data_pregao",
    columns="ticker",
    values="close"
).pct_change().dropna()
📌 Célula 4 — Média e covariância
mean_returns = returns.mean() * 252
cov_matrix = returns.cov() * 252
📌 Célula 5 — Simulação de carteiras
np.random.seed(42)

num_portfolios = 5000

results = []

for _ in range(num_portfolios):

    weights = np.random.random(len(mean_returns))
    weights = weights / np.sum(weights)

    portfolio_return = np.dot(weights, mean_returns)

    portfolio_vol = np.sqrt(
        np.dot(weights.T, np.dot(cov_matrix, weights))
    )

    sharpe = portfolio_return / portfolio_vol

    results.append({
        "retorno": portfolio_return,
        "volatilidade": portfolio_vol,
        "sharpe": sharpe,
        "pesos": weights
    })
📌 Célula 6 — Melhor carteira
results_df = pd.DataFrame(results)

best = results_df.sort_values("sharpe", ascending=False).iloc[0]

print("Melhor Sharpe:", best["sharpe"])
print("Retorno esperado:", best["retorno"])
print("Volatilidade:", best["volatilidade"])
📌 Célula 7 — Pesos ótimos
pesos_otimos = pd.Series(
    best["pesos"],
    index=mean_returns.index
)

print("\nPesos da carteira ótima:")
print(pesos_otimos.sort_values(ascending=False))
📌 Célula 8 — Retorno da carteira
portfolio_returns = returns.dot(pesos_otimos)

cum_portfolio = (1 + portfolio_returns).cumprod()

print("Retorno acumulado carteira:", cum_portfolio.iloc[-1] - 1)
📌 Célula 9 — Comparação simples
buy_hold = (1 + returns.mean(axis=1)).cumprod()

print("Carteira ótima:", cum_portfolio.iloc[-1] - 1)
print("Equal weight:", buy_hold.iloc[-1] - 1)
📊 O que você construiu agora

Você chegou no nível:

Forecast
→ Estratégia
→ Risco
→ Otimização de carteira
🧠 Resultado final

Isso aqui já é equivalente a:

# COMMAND ----------

11_portfolio_optimization
📌 Célula 1 — Imports
import pandas as pd
import numpy as np
📌 Célula 2 — Carregar dados
df = spark.table("workspace.default.gold_cotacoes").toPandas()

df["data_pregao"] = pd.to_datetime(df["data_pregao"])
df = df.sort_values(["ticker", "data_pregao"])
📌 Célula 3 — Retorno diário
returns = df.pivot(
    index="data_pregao",
    columns="ticker",
    values="close"
).pct_change().dropna()
📌 Célula 4 — Média e covariância
mean_returns = returns.mean() * 252
cov_matrix = returns.cov() * 252
📌 Célula 5 — Simulação de carteiras
np.random.seed(42)

num_portfolios = 5000

results = []

for _ in range(num_portfolios):

    weights = np.random.random(len(mean_returns))
    weights = weights / np.sum(weights)

    portfolio_return = np.dot(weights, mean_returns)

    portfolio_vol = np.sqrt(
        np.dot(weights.T, np.dot(cov_matrix, weights))
    )

    sharpe = portfolio_return / portfolio_vol

    results.append({
        "retorno": portfolio_return,
        "volatilidade": portfolio_vol,
        "sharpe": sharpe,
        "pesos": weights
    })
📌 Célula 6 — Melhor carteira
results_df = pd.DataFrame(results)

best = results_df.sort_values("sharpe", ascending=False).iloc[0]

print("Melhor Sharpe:", best["sharpe"])
print("Retorno esperado:", best["retorno"])
print("Volatilidade:", best["volatilidade"])
📌 Célula 7 — Pesos ótimos
pesos_otimos = pd.Series(
    best["pesos"],
    index=mean_returns.index
)

print("\nPesos da carteira ótima:")
print(pesos_otimos.sort_values(ascending=False))
📌 Célula 8 — Retorno da carteira
portfolio_returns = returns.dot(pesos_otimos)

cum_portfolio = (1 + portfolio_returns).cumprod()

print("Retorno acumulado carteira:", cum_portfolio.iloc[-1] - 1)
📌 Célula 9 — Comparação simples
buy_hold = (1 + returns.mean(axis=1)).cumprod()

print("Carteira ótima:", cum_portfolio.iloc[-1] - 1)
print("Equal weight:", buy_hold.iloc[-1] - 1)
📊 O que você construiu agora

Você chegou no nível:

Forecast
→ Estratégia
→ Risco
→ Otimização de carteira
🧠 Resultado final

Isso aqui já é equivalente a:

📈 um mini fundo quantitativo completo dentro do Databricks

🚀 Último nível possível (se quiser fechar com chave de ouro)

O próximo e último notebook seria:

12_final_presentation_dashboard

onde você:

junta tudo em um painel executivo
cria ranking de ativos
mostra carteira ótima
mostra forecast
mostra sinais
mostra risco

Se quiser, posso te levar para isso e transformar esse projeto em:

🧠 portfolio final estilo hedge fund / asset manager (nível entrevista top tier)

AGORA FINALMENTE ESCREVA UM NOTEBOOK QUE FAÇA CRUZAMENTO DE MÉDIAS MÓVEIS E XGBOOST E NO FINAL MOSTRE O QUE CADA UMA DELAS RECOMENDA EM UM SUMÁRIO 

Perfeito — agora você saiu do pipeline e entrou em modelagem quantitativa comparativa de verdade.

Vamos montar um notebook que faz:

Estratégia 1: Cruzamento de Médias Móveis (baseline técnico)
Estratégia 2: XGBoost (modelo supervisionado)
Comparação final das recomendações por ativo

# COMMAND ----------

Objetivo: montar uma carteira ótima usando os ativos e maximizar retorno ajustado ao risco (Sharpe).

Aqui você entra no território de:

📊 Markowitz / Modern Portfolio Theory

🧠 Ideia

Vamos usar:

retornos diários dos ativos
covariância entre eles
otimização de pesos

E encontrar:

carteira com maior Sharpe possível
📦 11_portfolio_optimization
📌 Célula 1 — Imports
import pandas as pd
import numpy as np
📌 Célula 2 — Carregar dados
df = spark.table("workspace.default.gold_cotacoes").toPandas()

df["data_pregao"] = pd.to_datetime(df["data_pregao"])
df = df.sort_values(["ticker", "data_pregao"])
📌 Célula 3 — Retorno diário
returns = df.pivot(
    index="data_pregao",
    columns="ticker",
    values="close"
).pct_change().dropna()
📌 Célula 4 — Média e covariância
mean_returns = returns.mean() * 252
cov_matrix = returns.cov() * 252
📌 Célula 5 — Simulação de carteiras
np.random.seed(42)

num_portfolios = 5000

results = []

for _ in range(num_portfolios):

    weights = np.random.random(len(mean_returns))
    weights = weights / np.sum(weights)

    portfolio_return = np.dot(weights, mean_returns)

    portfolio_vol = np.sqrt(
        np.dot(weights.T, np.dot(cov_matrix, weights))
    )

    sharpe = portfolio_return / portfolio_vol

    results.append({
        "retorno": portfolio_return,
        "volatilidade": portfolio_vol,
        "sharpe": sharpe,
        "pesos": weights
    })
📌 Célula 6 — Melhor carteira
results_df = pd.DataFrame(results)

best = results_df.sort_values("sharpe", ascending=False).iloc[0]

print("Melhor Sharpe:", best["sharpe"])
print("Retorno esperado:", best["retorno"])
print("Volatilidade:", best["volatilidade"])
📌 Célula 7 — Pesos ótimos
pesos_otimos = pd.Series(
    best["pesos"],
    index=mean_returns.index
)

print("\nPesos da carteira ótima:")
print(pesos_otimos.sort_values(ascending=False))
📌 Célula 8 — Retorno da carteira
portfolio_returns = returns.dot(pesos_otimos)

cum_portfolio = (1 + portfolio_returns).cumprod()

print("Retorno acumulado carteira:", cum_portfolio.iloc[-1] - 1)
📌 Célula 9 — Comparação simples
buy_hold = (1 + returns.mean(axis=1)).cumprod()

print("Carteira ótima:", cum_portfolio.iloc[-1] - 1)
print("Equal weight:", buy_hold.iloc[-1] - 1)
📊 O que você construiu agora

Você chegou no nível:

Forecast
→ Estratégia
→ Risco
→ Otimização de carteira
🧠 Resultado final

Isso aqui já é equivalente a:

# COMMAND ----------


