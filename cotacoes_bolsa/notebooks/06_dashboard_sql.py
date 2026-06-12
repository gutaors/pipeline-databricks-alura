# Databricks notebook source
🎯 O que este notebook entrega
Série histórica real
Previsão dos próximos 30 pregões
Junção das duas visões
Base pronta para gráficos no Databricks SQL / dashboards
📊 Célula 1 — Configurações
TABELA_SILVER = "workspace.default.silver_cotacoes"
TABELA_FORECAST = "workspace.default.prophet_forecast_close"

print("Silver:", TABELA_SILVER)
print("Forecast:", TABELA_FORECAST)
🔍 Célula 2 — Criar view unificada (histórico + previsão)
silver = spark.table(TABELA_SILVER)
forecast = spark.table(TABELA_FORECAST)
📅 Separar histórico
historico = (
    silver
    .select(
        "ticker",
        "data_pregao",
        "close"
    )
)
🔮 Preparar forecast
previsao = (
    forecast
    .select(
        "ticker",
        "ds",
        "yhat",
        "yhat_lower",
        "yhat_upper"
    )
)
🔗 Célula 3 — Padronizar nomes
historico = historico.withColumnRenamed("data_pregao", "ds")
historico = historico.withColumnRenamed("close", "valor_real")

previsao = previsao.withColumnRenamed("yhat", "valor_previsto")
🧩 Célula 4 — Criar view de consumo
historico.createOrReplaceTempView("vw_historico")
previsao.createOrReplaceTempView("vw_previsao")
📈 Célula 5 — SQL unificado (base para dashboard)
SELECT 
    ticker,
    ds,
    valor_real,
    NULL AS valor_previsto,
    'historico' AS tipo
FROM vw_historico

UNION ALL

SELECT 
    ticker,
    ds,
    NULL AS valor_real,
    valor_previsto,
    'previsao' AS tipo
FROM vw_previsao
⚠️ Converter em DataFrame
df_dashboard = spark.sql("""
SELECT 
    ticker,
    ds,
    valor_real,
    NULL AS valor_previsto,
    'historico' AS tipo
FROM vw_historico

UNION ALL

SELECT 
    ticker,
    ds,
    NULL AS valor_real,
    valor_previsto,
    'previsao' AS tipo
FROM vw_previsao
""")

display(df_dashboard)
📊 Célula 6 — Visualização pronta

No Databricks:

eixo X: ds
eixo Y: valor_real e valor_previsto
filtro: ticker
📌 Célula 7 — Criar view permanente
df_dashboard.createOrReplaceTempView("dashboard_cotacoes")

print("View dashboard_cotacoes criada.")
🧠 O que você ganhou aqui

Agora você tem:

Pipeline completo + camada de consumo

E pode fazer no Databricks:

gráfico linha histórico vs previsão
filtro por ticker
comparação de ativos
dashboards compartilháveis

# COMMAND ----------

🎯 O que este notebook entrega
Série histórica real
Previsão dos próximos 30 pregões
Junção das duas visões
Base pronta para gráficos no Databricks SQL / dashboards
📊 Célula 1 — Configurações
TABELA_SILVER = "workspace.default.silver_cotacoes"
TABELA_FORECAST = "workspace.default.prophet_forecast_close"

print("Silver:", TABELA_SILVER)
print("Forecast:", TABELA_FORECAST)
🔍 Célula 2 — Criar view unificada (histórico + previsão)
silver = spark.table(TABELA_SILVER)
forecast = spark.table(TABELA_FORECAST)
📅 Separar histórico
historico = (
    silver
    .select(
        "ticker",
        "data_pregao",
        "close"
    )
)
🔮 Preparar forecast
previsao = (
    forecast
    .select(
        "ticker",
        "ds",
        "yhat",
        "yhat_lower",
        "yhat_upper"
    )
)
🔗 Célula 3 — Padronizar nomes
historico = historico.withColumnRenamed("data_pregao", "ds")
historico = historico.withColumnRenamed("close", "valor_real")

previsao = previsao.withColumnRenamed("yhat", "valor_previsto")
🧩 Célula 4 — Criar view de consumo
historico.createOrReplaceTempView("vw_historico")
previsao.createOrReplaceTempView("vw_previsao")
📈 Célula 5 — SQL unificado (base para dashboard)
SELECT 
    ticker,
    ds,
    valor_real,
    NULL AS valor_previsto,
    'historico' AS tipo
FROM vw_historico

UNION ALL

SELECT 
    ticker,
    ds,
    NULL AS valor_real,
    valor_previsto,
    'previsao' AS tipo
FROM vw_previsao
⚠️ Converter em DataFrame
df_dashboard = spark.sql("""
SELECT 
    ticker,
    ds,
    valor_real,
    NULL AS valor_previsto,
    'historico' AS tipo
FROM vw_historico

UNION ALL

SELECT 
    ticker,
    ds,
    NULL AS valor_real,
    valor_previsto,
    'previsao' AS tipo
FROM vw_previsao
""")

display(df_dashboard)
📊 Célula 6 — Visualização pronta

No Databricks:

eixo X: ds
eixo Y: valor_real e valor_previsto
filtro: ticker
📌 Célula 7 — Criar view permanente
df_dashboard.createOrReplaceTempView("dashboard_cotacoes")

print("View dashboard_cotacoes criada.")
🧠 O que você ganhou aqui

Agora você tem:

Pipeline completo + camada de consumo

E pode fazer no Databricks:

gráfico linha histórico vs previsão
filtro por ticker
comparação de ativos
dashboards compartilháveis
