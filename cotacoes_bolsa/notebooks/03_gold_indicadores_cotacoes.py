# Databricks notebook source
# MAGIC %md
# MAGIC Indicadores que vamos calcular
# MAGIC
# MAGIC Para cada ticker:
# MAGIC
# MAGIC fechamento (close)
# MAGIC retorno diário
# MAGIC variação percentual diária
# MAGIC média móvel de 20 dias
# MAGIC média móvel de 50 dias
# MAGIC volatilidade de 20 dias

# COMMAND ----------

#Célula 1 — Configurações
from datetime import datetime

TABELA_SILVER = "workspace.default.silver_cotacoes"
TABELA_GOLD = "workspace.default.gold_cotacoes"

print("Silver:", TABELA_SILVER)
print("Gold:", TABELA_GOLD)



# COMMAND ----------



#Célula 2 — Validar Silver
if not spark.catalog.tableExists(TABELA_SILVER):
    raise Exception(
        f"A tabela {TABELA_SILVER} não existe."
    )

print("Tabela Silver encontrada.")


# COMMAND ----------


#Célula 3 — Ler Silver
silver_df = spark.table(TABELA_SILVER)

display(silver_df)



# COMMAND ----------


#Célula 4 — Definir janela por ticker
from pyspark.sql.window import Window

janela = (
    Window
        .partitionBy("ticker")
        .orderBy("data_pregao")
)



# COMMAND ----------


#Célula 5 — Retorno diário
# Fórmula: (close / close_anterior) - 1
from pyspark.sql.functions import lag, col

gold_df = (
    silver_df
        .withColumn(
            "close_anterior",
            lag("close").over(janela)
        )
        .withColumn(
            "retorno_d1",
            (
                col("close") / col("close_anterior")
            ) - 1
        )
)


# COMMAND ----------


#Célula 6 — Variação percentual diária
# Em termos práticos será igual ao retorno, mas deixaremos uma coluna mais amigável para consumo.

gold_df = gold_df.withColumn(
    "variacao_percentual",
    col("retorno_d1") * 100
)


# COMMAND ----------


#Célula 7 — Média móvel de 20 dias
from pyspark.sql.functions import avg

janela_mm20 = (
    janela
        .rowsBetween(-19, 0)
)

gold_df = gold_df.withColumn(
    "mm20",
    avg("close").over(janela_mm20)
)


# COMMAND ----------



#Célula 8 — Média móvel de 50 dias
janela_mm50 = (
    janela
        .rowsBetween(-49, 0)
)

gold_df = gold_df.withColumn(
    "mm50",
    avg("close").over(janela_mm50)
)



# COMMAND ----------


#Célula 9 — Volatilidade de 20 dias

#Vamos usar o desvio padrão dos retornos diários.

from pyspark.sql.functions import stddev

janela_vol20 = (
    janela
        .rowsBetween(-19, 0)
)

gold_df = gold_df.withColumn(
    "volatilidade_20d",
    stddev("retorno_d1").over(janela_vol20)
)



# COMMAND ----------

#
#Célula 10 — Selecionar colunas finais
gold_df = gold_df.select(
    "ticker",
    "data_pregao",
    "close",
    "retorno_d1",
    "variacao_percentual",
    "mm20",
    "mm50",
    "volatilidade_20d",
    "volume"
)



# COMMAND ----------



#Célula 11 — Visualizar
display(
    gold_df.orderBy(
        "ticker",
        "data_pregao"
    )
)


# COMMAND ----------


#Célula 12 — Gravar Gold
(
    gold_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(TABELA_GOLD)
)

print("Tabela Gold atualizada.")


# COMMAND ----------


#Célula 13 — Validar
gold_final = spark.table(TABELA_GOLD)

display(gold_final)


# COMMAND ----------


#Célula 14 — Resumo
total = gold_final.count()

tickers = (
    gold_final
        .select("ticker")
        .distinct()
        .count()
)

ultima_data = (
    gold_final
        .agg({"data_pregao": "max"})
        .collect()[0][0]
)

print("\n===== RESUMO =====")

print("Tabela Gold:", TABELA_GOLD)

print("Total de linhas:", total)

print("Quantidade de tickers:", tickers)

print("Última data:", ultima_data)

print(
    "Execução concluída em:",
    datetime.now().strftime("%Y-%m-%d %H:%M:%S")
)


# COMMAND ----------


