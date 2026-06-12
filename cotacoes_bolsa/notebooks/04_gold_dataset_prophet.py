# Databricks notebook source
Excelente. Agora que o pipeline diário está pronto, eu faria o próximo notebook voltado para o objetivo que você comentou várias vezes ao longo das nossas conversas: usar os dados para previsão de preços.

O próximo notebook seria:

04_gold_dataset_prophet

Objetivo:

Transformar a gold_cotacoes em datasets prontos para o Prophet.

Fluxo
workspace.default.gold_cotacoes
            ↓
Selecionar ticker
            ↓
Criar colunas ds e y
            ↓
Gerar tabela prophet_dataset
O que o Prophet espera?

O Prophet trabalha com exatamente duas colunas obrigatórias:

ds	y
2026-06-08	35.12
2026-06-09	35.45
2026-06-10	35.90

Onde:

ds = data;
y = valor a ser previsto.
Notebook: 04_gold_dataset_prophet
Célula 1 — Configurações
from datetime import datetime

TABELA_GOLD = "workspace.default.gold_cotacoes"
TABELA_PROPHET = "workspace.default.prophet_dataset"

print("Gold:", TABELA_GOLD)
print("Prophet:", TABELA_PROPHET)
Célula 2 — Validar Gold
if not spark.catalog.tableExists(TABELA_GOLD):
    raise Exception(
        f"{TABELA_GOLD} não existe."
    )

print("Gold encontrada.")
Célula 3 — Ler Gold
gold_df = spark.table(TABELA_GOLD)

display(gold_df)
Célula 4 — Selecionar colunas para Prophet

Vamos prever o preço de fechamento (close).

from pyspark.sql.functions import col

prophet_df = (
    gold_df
        .select(
            col("ticker"),
            col("data_pregao").alias("ds"),
            col("close").alias("y")
        )
)
Célula 5 — Remover nulos
prophet_df = prophet_df.dropna(
    subset=["ds", "y"]
)
Célula 6 — Ordenar
prophet_df = prophet_df.orderBy(
    "ticker",
    "ds"
)
Célula 7 — Visualizar
display(prophet_df)

Exemplo:

ticker	ds	y
PETR4.SA	2026-06-08	35.12
PETR4.SA	2026-06-09	35.45
PETR4.SA	2026-06-10	35.90
Célula 8 — Gravar tabela
(
    prophet_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(TABELA_PROPHET)
)

print("Tabela Prophet atualizada.")
Célula 9 — Resumo
total = prophet_df.count()

tickers = (
    prophet_df
        .select("ticker")
        .distinct()
        .count()
)

ultima_data = (
    prophet_df
        .agg({"ds": "max"})
        .collect()[0][0]
)

print("\n===== RESUMO =====")

print("Tabela:", TABELA_PROPHET)

print("Total de linhas:", total)

print("Quantidade de tickers:", tickers)

print("Última data:", ultima_data)

print(
    "Execução concluída em:",
    datetime.now().strftime("%Y-%m-%d %H:%M:%S")
)
Resultado

Você terá:

workspace.default.prophet_dataset

com este formato:

ticker	ds	y
PETR4.SA	2026-06-08	35.12
PETR4.SA	2026-06-09	35.45
PETR4.SA	2026-06-10	35.90
VALE3.SA	2026-06-08	58.31
VALE3.SA	2026-06-09	57.98
O que eu faria depois?

O próximo notebook seria:

05_previsao_prophet

Ele faria automaticamente:

workspace.default.prophet_dataset
            ↓
Treinar um Prophet para cada ticker
            ↓
Gerar previsão para os próximos 30 dias
            ↓
Salvar em:
workspace.default.prophet_forecast

Assim, o seu pipeline completo evoluiria para:

Bronze
↓
Silver
↓
Gold
↓
Dataset Prophet
↓
Previsões
↓
Dashboard / Streamlit

E aí você passaria a ter não apenas um pipeline de engenharia de dados, mas um pipeline completo de engenharia + machine learning para previsão de ações dentro do Databricks Free Edition.

PROXIMO

# COMMAND ----------

Excelente. Agora que o pipeline diário está pronto, eu faria o próximo notebook voltado para o objetivo que você comentou várias vezes ao longo das nossas conversas: usar os dados para previsão de preços.

O próximo notebook seria:

04_gold_dataset_prophet

Objetivo:

Transformar a gold_cotacoes em datasets prontos para o Prophet.

Fluxo
workspace.default.gold_cotacoes
            ↓
Selecionar ticker
            ↓
Criar colunas ds e y
            ↓
Gerar tabela prophet_dataset
O que o Prophet espera?

O Prophet trabalha com exatamente duas colunas obrigatórias:

ds	y
2026-06-08	35.12
2026-06-09	35.45
2026-06-10	35.90

Onde:

ds = data;
y = valor a ser previsto.
Notebook: 04_gold_dataset_prophet
Célula 1 — Configurações
from datetime import datetime

TABELA_GOLD = "workspace.default.gold_cotacoes"
TABELA_PROPHET = "workspace.default.prophet_dataset"

print("Gold:", TABELA_GOLD)
print("Prophet:", TABELA_PROPHET)
Célula 2 — Validar Gold
if not spark.catalog.tableExists(TABELA_GOLD):
    raise Exception(
        f"{TABELA_GOLD} não existe."
    )

print("Gold encontrada.")
Célula 3 — Ler Gold
gold_df = spark.table(TABELA_GOLD)

display(gold_df)
Célula 4 — Selecionar colunas para Prophet

Vamos prever o preço de fechamento (close).

from pyspark.sql.functions import col

prophet_df = (
    gold_df
        .select(
            col("ticker"),
            col("data_pregao").alias("ds"),
            col("close").alias("y")
        )
)
Célula 5 — Remover nulos
prophet_df = prophet_df.dropna(
    subset=["ds", "y"]
)
Célula 6 — Ordenar
prophet_df = prophet_df.orderBy(
    "ticker",
    "ds"
)
Célula 7 — Visualizar
display(prophet_df)

Exemplo:

ticker	ds	y
PETR4.SA	2026-06-08	35.12
PETR4.SA	2026-06-09	35.45
PETR4.SA	2026-06-10	35.90
Célula 8 — Gravar tabela
(
    prophet_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(TABELA_PROPHET)
)

print("Tabela Prophet atualizada.")
Célula 9 — Resumo
total = prophet_df.count()

tickers = (
    prophet_df
        .select("ticker")
        .distinct()
        .count()
)

ultima_data = (
    prophet_df
        .agg({"ds": "max"})
        .collect()[0][0]
)

print("\n===== RESUMO =====")

print("Tabela:", TABELA_PROPHET)

print("Total de linhas:", total)

print("Quantidade de tickers:", tickers)

print("Última data:", ultima_data)

print(
    "Execução concluída em:",
    datetime.now().strftime("%Y-%m-%d %H:%M:%S")
)
Resultado

Você terá:

workspace.default.prophet_dataset

com este formato:

ticker	ds	y
PETR4.SA	2026-06-08	35.12
PETR4.SA	2026-06-09	35.45
PETR4.SA	2026-06-10	35.90
VALE3.SA	2026-06-08	58.31
VALE3.SA	2026-06-09	57.98
O que eu faria depois?

O próximo notebook seria:

05_previsao_prophet

Ele faria automaticamente:

workspace.default.prophet_dataset
            ↓
Treinar um Prophet para cada ticker
            ↓
Gerar previsão para os próximos 30 dias
            ↓
Salvar em:
workspace.default.prophet_forecast

Assim, o seu pipeline completo evoluiria para:

Bronze
↓
Silver
↓
Gold
↓
Dataset Prophet
↓
Previsões
↓
Dashboard / Streamlit

E aí você passaria a ter não apenas um pipeline de engenharia de dados, mas um pipeline completo de engenharia + machine learning para previsão de ações dentro do Databricks Free Edition.

PROXIMO
