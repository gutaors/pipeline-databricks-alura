# Databricks notebook source
07_streamlit_app (App interativo de cotações)

Objetivo: criar uma interface estilo “mini Bloomberg” para visualizar histórico + indicadores + previsão.

🎯 O que esse app vai fazer
Selecionar ticker
Ver histórico (Silver)
Ver indicadores (Gold)
Ver previsão (Prophet)
Comparar tudo em um gráfico interativo
🧠 Conceito

Você já tem tudo pronto em Delta:

workspace.default.silver_cotacoes
workspace.default.gold_cotacoes
workspace.default.prophet_forecast_close

Agora só vamos consumir isso de forma interativa.

📦 07_streamlit_app
⚠️ Importante

No Databricks, Streamlit pode rodar como:

Notebook + streamlit local (ou)
App dentro do workspace (se habilitado)

Vou te entregar a versão Notebook Streamlit-ready, que funciona em qualquer ambiente.

📌 Célula 1 — Instalar Streamlit
%pip install streamlit plotly
📌 Célula 2 — Imports
import streamlit as st
import pandas as pd
import plotly.graph_objects as go
from datetime import datetime
📌 Célula 3 — Carregar dados
silver = spark.table("workspace.default.silver_cotacoes").toPandas()
gold = spark.table("workspace.default.gold_cotacoes").toPandas()
forecast = spark.table("workspace.default.prophet_forecast_close").toPandas()
📌 Célula 4 — Preparação
silver["data_pregao"] = pd.to_datetime(silver["data_pregao"])
forecast["ds"] = pd.to_datetime(forecast["ds"])
📌 Célula 5 — Sidebar (seleção de ativo)
st.title("📊 Cotacoes Bolsa - Dashboard")

tickers = sorted(silver["ticker"].unique())

ticker = st.sidebar.selectbox(
    "Selecione o ticker",
    tickers
)
📌 Célula 6 — Filtrar dados
hist = silver[silver["ticker"] == ticker]
pred = forecast[forecast["ticker"] == ticker]
📌 Célula 7 — Gráfico principal (histórico + previsão)
fig = go.Figure()

# Histórico
fig.add_trace(go.Scatter(
    x=hist["data_pregao"],
    y=hist["close"],
    name="Histórico",
    line=dict(color="blue")
))

# Previsão
fig.add_trace(go.Scatter(
    x=pred["ds"],
    y=pred["yhat"],
    name="Previsão",
    line=dict(color="orange")
))

fig.add_trace(go.Scatter(
    x=pred["ds"],
    y=pred["yhat_upper"],
    name="Upper",
    line=dict(width=0),
    showlegend=False
))

fig.add_trace(go.Scatter(
    x=pred["ds"],
    y=pred["yhat_lower"],
    name="Lower",
    fill="tonexty",
    fillcolor="rgba(255,165,0,0.2)",
    line=dict(width=0),
    showlegend=True
))

st.plotly_chart(fig, use_container_width=True)
📌 Célula 8 — Indicadores (Gold)
g = gold[gold["ticker"] == ticker].tail(1)

st.subheader("📈 Indicadores")

st.write(g[[
    "close",
    "retorno_d1",
    "mm20",
    "mm50",
    "volatilidade_20d"
]])
📌 Célula 9 — Insights automáticos
ult = hist.sort_values("data_pregao").iloc[-1]["close"]
prev = hist.sort_values("data_pregao").iloc[-2]["close"]

var = (ult / prev - 1) * 100

st.subheader("📊 Insight rápido")

if var > 0:
    st.success(f"Tendência positiva: {var:.2f}%")
else:
    st.error(f"Tendência negativa: {var:.2f}%")
🧠 O que você construiu agora

Você saiu disso:

Pipeline de dados

Para isso:

Sistema completo de análise de ações
🧩 Arquitetura final do projeto
Bronze → Silver → Gold → Prophet → Forecast → Dashboard → Streamlit App
🚀 Se quiser continuar evoluindo

Os próximos upgrades naturais seriam:

1. Ranking de ações
melhor tendência
menor volatilidade
maior retorno esperado
2. Sistema de sinais
BUY / SELL / HOLD
3. Modelo mais avançado
XGBoost ou LSTM para retornos

# COMMAND ----------

07_streamlit_app (App interativo de cotações)

Objetivo: criar uma interface estilo “mini Bloomberg” para visualizar histórico + indicadores + previsão.

🎯 O que esse app vai fazer
Selecionar ticker
Ver histórico (Silver)
Ver indicadores (Gold)
Ver previsão (Prophet)
Comparar tudo em um gráfico interativo
🧠 Conceito

Você já tem tudo pronto em Delta:

workspace.default.silver_cotacoes
workspace.default.gold_cotacoes
workspace.default.prophet_forecast_close

Agora só vamos consumir isso de forma interativa.

📦 07_streamlit_app
⚠️ Importante

No Databricks, Streamlit pode rodar como:

Notebook + streamlit local (ou)
App dentro do workspace (se habilitado)

Vou te entregar a versão Notebook Streamlit-ready, que funciona em qualquer ambiente.

📌 Célula 1 — Instalar Streamlit
%pip install streamlit plotly
📌 Célula 2 — Imports
import streamlit as st
import pandas as pd
import plotly.graph_objects as go
from datetime import datetime
📌 Célula 3 — Carregar dados
silver = spark.table("workspace.default.silver_cotacoes").toPandas()
gold = spark.table("workspace.default.gold_cotacoes").toPandas()
forecast = spark.table("workspace.default.prophet_forecast_close").toPandas()
📌 Célula 4 — Preparação
silver["data_pregao"] = pd.to_datetime(silver["data_pregao"])
forecast["ds"] = pd.to_datetime(forecast["ds"])
📌 Célula 5 — Sidebar (seleção de ativo)
st.title("📊 Cotacoes Bolsa - Dashboard")

tickers = sorted(silver["ticker"].unique())

ticker = st.sidebar.selectbox(
    "Selecione o ticker",
    tickers
)
📌 Célula 6 — Filtrar dados
hist = silver[silver["ticker"] == ticker]
pred = forecast[forecast["ticker"] == ticker]
📌 Célula 7 — Gráfico principal (histórico + previsão)
fig = go.Figure()

# Histórico
fig.add_trace(go.Scatter(
    x=hist["data_pregao"],
    y=hist["close"],
    name="Histórico",
    line=dict(color="blue")
))

# Previsão
fig.add_trace(go.Scatter(
    x=pred["ds"],
    y=pred["yhat"],
    name="Previsão",
    line=dict(color="orange")
))

fig.add_trace(go.Scatter(
    x=pred["ds"],
    y=pred["yhat_upper"],
    name="Upper",
    line=dict(width=0),
    showlegend=False
))

fig.add_trace(go.Scatter(
    x=pred["ds"],
    y=pred["yhat_lower"],
    name="Lower",
    fill="tonexty",
    fillcolor="rgba(255,165,0,0.2)",
    line=dict(width=0),
    showlegend=True
))

st.plotly_chart(fig, use_container_width=True)
📌 Célula 8 — Indicadores (Gold)
g = gold[gold["ticker"] == ticker].tail(1)

st.subheader("📈 Indicadores")

st.write(g[[
    "close",
    "retorno_d1",
    "mm20",
    "mm50",
    "volatilidade_20d"
]])
📌 Célula 9 — Insights automáticos
ult = hist.sort_values("data_pregao").iloc[-1]["close"]
prev = hist.sort_values("data_pregao").iloc[-2]["close"]

var = (ult / prev - 1) * 100

st.subheader("📊 Insight rápido")

if var > 0:
    st.success(f"Tendência positiva: {var:.2f}%")
else:
    st.error(f"Tendência negativa: {var:.2f}%")
🧠 O que você construiu agora

Você saiu disso:

Pipeline de dados

Para isso:

Sistema completo de análise de ações
🧩 Arquitetura final do projeto
Bronze → Silver → Gold → Prophet → Forecast → Dashboard → Streamlit App
🚀 Se quiser continuar evoluindo

Os próximos upgrades naturais seriam:

1. Ranking de ações
melhor tendência
menor volatilidade
maior retorno esperado
2. Sistema de sinais
BUY / SELL / HOLD
3. Modelo mais avançado
XGBoost ou LSTM para retornos
