# Databricks notebook source
# MAGIC %md
# MAGIC Fluxo:
# MAGIC
# MAGIC 00_pipeline_diario
# MAGIC         ↓
# MAGIC 01_bronze_coleta_cotacoes
# MAGIC         ↓
# MAGIC 02_silver_tratamento_cotacoes
# MAGIC         ↓
# MAGIC 03_gold_indicadores_cotacoes

# COMMAND ----------

#%run ./01_bronze_coleta_cotacoes

#%run ./02_silver_tratamento_cotacoes

#%run ./03_gold_indicadores_cotacoes

# COMMAND ----------

#Célula 1 — Início da execução
from datetime import datetime

inicio = datetime.now()

print("=" * 60)
print("PIPELINE DIÁRIO DE COTAÇÕES")
print("=" * 60)

print(
    "Iniciado em:",
    inicio.strftime("%Y-%m-%d %H:%M:%S")
)



# COMMAND ----------


#Célula 2 — Executar Bronze
print("\n[1/3] Executando Bronze...")

try:

    %run ./01_bronze_coleta_cotacoes.ipynb

    print("✓ Bronze concluído.")

except Exception as e:

    if "Fim da execução" in str(e):
        print("ℹ️ Bronze: Nenhum dado novo para coletar.")
    else:
        print("✗ Erro no Bronze:")
        print(e)
        raise


# COMMAND ----------


#Célula 3 — Executar Silver
print("\n[2/3] Executando Silver...")

try:

    %run ./02_silver_tratamento_cotacoes.ipynb

    print("✓ Silver concluído.")

except Exception as e:

    print("✗ Erro no Silver:")
    print(e)

    raise


# COMMAND ----------


#Célula 4 — Executar Gold
print("\n[3/3] Executando Gold...")

try:

    %run ./03_gold_indicadores_cotacoes.ipynb

    print("✓ Gold concluído.")

except Exception as e:

    print("✗ Erro no Gold:")
    print(e)

    raise



# COMMAND ----------


#Célula 5 — Resumo do pipeline
fim = datetime.now()

duracao = fim - inicio

print("\n" + "=" * 60)
print("PIPELINE FINALIZADO")
print("=" * 60)

print(
    "Início:",
    inicio.strftime("%Y-%m-%d %H:%M:%S")
)

print(
    "Fim:",
    fim.strftime("%Y-%m-%d %H:%M:%S")
)

print("Duração:", duracao)

print("\nEtapas executadas:")

print("✓ Bronze")
print("✓ Silver")
print("✓ Gold")

# COMMAND ----------


