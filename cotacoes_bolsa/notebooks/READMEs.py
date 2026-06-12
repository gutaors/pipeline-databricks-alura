# Databricks notebook source
# MAGIC %md
# MAGIC Para seguir a convenção do Medallion Architecture do Databricks (Bronze → Silver → Gold), eu sugiro que os notebooks também deixem explícita a camada em que atuam. Isso facilita muito a manutenção do projeto e fica excelente para portfólio.

# COMMAND ----------

# MAGIC %md
# MAGIC Opção 1 — Mais alinhada ao Databricks (minha favorita)
# MAGIC 01_bronze_coleta_cotacoes
# MAGIC 02_silver_tratamento_cotacoes
# MAGIC 03_gold_indicadores_cotacoes
# MAGIC Responsabilidades
# MAGIC
# MAGIC 01_bronze_coleta_cotacoes
# MAGIC
# MAGIC Ler tickers.csv;
# MAGIC Buscar dados no yfinance;
# MAGIC Gravar dados brutos em bronze_cotacoes.
# MAGIC
# MAGIC 02_silver_tratamento_cotacoes
# MAGIC
# MAGIC Remover duplicidades;
# MAGIC Padronizar tipos;
# MAGIC Garantir uma linha por ticker por dia;
# MAGIC Gravar em silver_cotacoes.
# MAGIC
# MAGIC 03_gold_indicadores_cotacoes
# MAGIC
# MAGIC Criar métricas para consumo;
# MAGIC Médias móveis;
# MAGIC Retornos;
# MAGIC Volatilidade;
# MAGIC Features para Prophet/LSTM;
# MAGIC Gravar em gold_cotacoes.

# COMMAND ----------

# MAGIC %md
# MAGIC Fluxo completo
# MAGIC tickers.csv
# MAGIC      ↓
# MAGIC 01_bronze_coleta_cotacoes
# MAGIC      ↓
# MAGIC bronze_cotacoes
# MAGIC      ↓
# MAGIC 02_silver_tratamento_cotacoes
# MAGIC      ↓
# MAGIC silver_cotacoes
# MAGIC      ↓
# MAGIC 03_gold_indicadores_cotacoes
# MAGIC      ↓
# MAGIC gold_cotacoes
# MAGIC      ↓
# MAGIC SQL • Dashboards • Prophet • LSTM • Streamlit

# COMMAND ----------

# MAGIC %md
# MAGIC '''
# MAGIC cotacoes_bolsa/
# MAGIC │
# MAGIC ├── arquivos/
# MAGIC │   └── tickers.csv
# MAGIC │
# MAGIC ├── notebooks/
# MAGIC │   ├── 01_bronze_coleta_cotacoes
# MAGIC │   ├── 02_silver_tratamento_cotacoes
# MAGIC │   └── 03_gold_indicadores_cotacoes
# MAGIC │
# MAGIC └── tabelas/
# MAGIC     ├── bronze_cotacoes
# MAGIC     ├── silver_cotacoes
# MAGIC     └── gold_cotacoes
# MAGIC     '''

# COMMAND ----------

# MAGIC %md
# MAGIC 01_bronze_coleta_cotacoes
# MAGIC
# MAGIC Objetivo: ingestão dos dados.
# MAGIC
# MAGIC Responsabilidades:
# MAGIC
# MAGIC Ler o arquivo tickers.csv;
# MAGIC Buscar as cotações históricas pelo yfinance;
# MAGIC Adicionar metadados de carga;
# MAGIC Gravar os dados brutos em bronze_cotacoes.
# MAGIC
# MAGIC Estrutura sugerida da tabela Bronze:
# MAGIC
# MAGIC ticker	data_pregao	open	high	low	close	adj_close	volume	data_carga
# MAGIC
# MAGIC A Bronze deve preservar os dados o mais próximo possível da origem.

# COMMAND ----------


