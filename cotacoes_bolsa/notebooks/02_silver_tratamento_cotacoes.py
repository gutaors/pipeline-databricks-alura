# Databricks notebook source
# 02_silver_tratamento_cotacoes

## Célula 1 — Configurações


from datetime import datetime

TABELA_BRONZE = "workspace.default.bronze_cotacoes"
TABELA_SILVER = "workspace.default.silver_cotacoes"

print("Tabela Bronze:", TABELA_BRONZE)
print("Tabela Silver:", TABELA_SILVER)



# COMMAND ----------


## Célula 2 — Validar existência da Bronze


if not spark.catalog.tableExists(TABELA_BRONZE):
    raise Exception(
        f"A tabela {TABELA_BRONZE} não existe."
    )

print("Tabela Bronze encontrada.")



# COMMAND ----------


## Célula 3 — Ler a Bronze


bronze_df = spark.table(TABELA_BRONZE)

display(bronze_df)





# COMMAND ----------

## Célula 4 — Quantidade inicial


total_bronze = bronze_df.count()

print("Linhas na Bronze:", total_bronze)




# COMMAND ----------

## Célula 5 — Ajustar tipos


from pyspark.sql.functions import col

silver_df = (
    bronze_df
        .withColumn(
            "data_pregao",
            col("data_pregao").cast("date")
        )
        .withColumn(
            "open",
            col("open").cast("double")
        )
        .withColumn(
            "high",
            col("high").cast("double")
        )
        .withColumn(
            "low",
            col("low").cast("double")
        )
        .withColumn(
            "close",
            col("close").cast("double")
        )
        .withColumn(
            "adj_close",
            col("adj_close").cast("double")
        )
        .withColumn(
            "volume",
            col("volume").cast("long")
        )
)




# COMMAND ----------

## Célula 6 — Remover duplicidades

silver_df = silver_df.dropDuplicates(
    ["ticker", "data_pregao"]
)

display(silver_df)



# COMMAND ----------

## Célula 7 — Ordenar


silver_df = silver_df.orderBy(
    "ticker",
    "data_pregao"
)




# COMMAND ----------


## Célula 8 — Contagem final


total_silver = silver_df.count()

print("Linhas após tratamento:",
      total_silver)

print("Duplicidades removidas:",
      total_bronze - total_silver)



# COMMAND ----------


## Célula 9 — Gravar a Silver

(
    silver_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(TABELA_SILVER)
)

print("Tabela Silver atualizada.")


# COMMAND ----------


## Célula 10 — Validar resultado
silver_final = spark.table(TABELA_SILVER)

display(silver_final)


# COMMAND ----------


## Célula 11 — Resumo

qtd_tickers = (
    silver_final
        .select("ticker")
        .distinct()
        .count()
)

ultima_data = (
    silver_final
        .agg({"data_pregao": "max"})
        .collect()[0][0]
)

print("\n===== RESUMO =====")

print("Tabela Silver:",
      TABELA_SILVER)

print("Total de linhas:",
      total_silver)

print("Quantidade de tickers:",
      qtd_tickers)

print("Última data disponível:",
      ultima_data)

print(
    "Execução concluída em:",
    datetime.now().strftime("%Y-%m-%d %H:%M:%S")
)


# COMMAND ----------


