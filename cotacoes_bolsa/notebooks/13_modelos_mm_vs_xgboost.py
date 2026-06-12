# Databricks notebook source
Visão geral
Gold (close)
   ↓
Features (lags + médias móveis)
   ↓
Modelo 1: Cross MA
Modelo 2: XGBoost
   ↓
Recomendação final
📦 NOTEBOOK COMPLETO
📌 Célula 1 — Imports
import pandas as pd
import numpy as np

from xgboost import XGBClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score
📌 Célula 2 — Carregar dados
df = spark.table("workspace.default.gold_cotacoes").toPandas()

df["data_pregao"] = pd.to_datetime(df["data_pregao"])
df = df.sort_values(["ticker", "data_pregao"])
📌 Célula 3 — Criar features
df["retorno"] = df.groupby("ticker")["close"].pct_change()

df["ma10"] = df.groupby("ticker")["close"].transform(lambda x: x.rolling(10).mean())
df["ma50"] = df.groupby("ticker")["close"].transform(lambda x: x.rolling(50).mean())

df["lag1"] = df.groupby("ticker")["close"].shift(1)
df["lag2"] = df.groupby("ticker")["close"].shift(2)

df["target"] = (df["close"].shift(-1) > df["close"]).astype(int)
📌 Célula 4 — Remover nulos
df = df.dropna()
📊 ESTRATÉGIA 1 — MÉDIAS MÓVEIS
📌 Célula 5 — Sinal MA
df["signal_ma"] = np.where(df["ma10"] > df["ma50"], 1, -1)
🤖 ESTRATÉGIA 2 — XGBOOST
📌 Célula 6 — Treino por ticker
features = ["ma10", "ma50", "lag1", "lag2"]

resultados = []

for ticker, grupo in df.groupby("ticker"):

    X = grupo[features]
    y = grupo["target"]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, shuffle=False, test_size=0.2
    )

    model = XGBClassifier(
        n_estimators=100,
        max_depth=3,
        learning_rate=0.1,
        eval_metric="logloss"
    )

    model.fit(X_train, y_train)

    pred = model.predict(X_test)

    acc = accuracy_score(y_test, pred)

    grupo["pred_xgb"] = model.predict(X)

    # última recomendação
    ultima_xgb = grupo["pred_xgb"].iloc[-1]

    resultados.append({
        "ticker": ticker,
        "acc_xgboost": acc,
        "recomendacao_xgb": "BUY" if ultima_xgb == 1 else "SELL",
        "recomendacao_ma": "BUY" if grupo["signal_ma"].iloc[-1] == 1 else "SELL"
    })
📌 Célula 7 — Resultado final
final_df = pd.DataFrame(resultados)

display(final_df.sort_values("acc_xgboost", ascending=False))
📌 Célula 8 — SUMÁRIO FINAL (o mais importante)
summary = final_df.copy()

summary["concordancia"] = np.where(
    summary["recomendacao_xgb"] == summary["recomendacao_ma"],
    "CONVERGENTE",
    "DIVERGENTE"
)

display(summary)
📌 Célula 9 — Ranking de qualidade
print("\n===== RANKING XGBOOST =====")
print(final_df.sort_values("acc_xgboost", ascending=False))
📌 Célula 10 — Insight executivo
buy_count = (summary["recomendacao_xgb"] == "BUY").sum()
sell_count = (summary["recomendacao_xgb"] == "SELL").sum()

print("\n===== SUMÁRIO EXECUTIVO =====")
print("BUY (XGB):", buy_count)
print("SELL (XGB):", sell_count)
print("Concordância MA vs XGB:", (summary["concordancia"] == "CONVERGENTE").mean())
📊 O que esse notebook entrega

Você agora tem:

ticker	MA	XGBoost	concordância
PETR4.SA	BUY	SELL	divergente
VALE3.SA	BUY	BUY	convergente
🧠 O que você construiu no projeto inteiro

Agora seu sistema completo é:

Pipeline (dados)
→ Forecast (Prophet)
→ Sinais (MA)
→ ML (XGBoost)
→ Backtest
→ Risco
→ Carteira
→ Comparação de modelos

# COMMAND ----------

Visão geral
Gold (close)
   ↓
Features (lags + médias móveis)
   ↓
Modelo 1: Cross MA
Modelo 2: XGBoost
   ↓
Recomendação final
📦 NOTEBOOK COMPLETO
📌 Célula 1 — Imports
import pandas as pd
import numpy as np

from xgboost import XGBClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score
📌 Célula 2 — Carregar dados
df = spark.table("workspace.default.gold_cotacoes").toPandas()

df["data_pregao"] = pd.to_datetime(df["data_pregao"])
df = df.sort_values(["ticker", "data_pregao"])
📌 Célula 3 — Criar features
df["retorno"] = df.groupby("ticker")["close"].pct_change()

df["ma10"] = df.groupby("ticker")["close"].transform(lambda x: x.rolling(10).mean())
df["ma50"] = df.groupby("ticker")["close"].transform(lambda x: x.rolling(50).mean())

df["lag1"] = df.groupby("ticker")["close"].shift(1)
df["lag2"] = df.groupby("ticker")["close"].shift(2)

df["target"] = (df["close"].shift(-1) > df["close"]).astype(int)
📌 Célula 4 — Remover nulos
df = df.dropna()
📊 ESTRATÉGIA 1 — MÉDIAS MÓVEIS
📌 Célula 5 — Sinal MA
df["signal_ma"] = np.where(df["ma10"] > df["ma50"], 1, -1)
🤖 ESTRATÉGIA 2 — XGBOOST
📌 Célula 6 — Treino por ticker
features = ["ma10", "ma50", "lag1", "lag2"]

resultados = []

for ticker, grupo in df.groupby("ticker"):

    X = grupo[features]
    y = grupo["target"]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, shuffle=False, test_size=0.2
    )

    model = XGBClassifier(
        n_estimators=100,
        max_depth=3,
        learning_rate=0.1,
        eval_metric="logloss"
    )

    model.fit(X_train, y_train)

    pred = model.predict(X_test)

    acc = accuracy_score(y_test, pred)

    grupo["pred_xgb"] = model.predict(X)

    # última recomendação
    ultima_xgb = grupo["pred_xgb"].iloc[-1]

    resultados.append({
        "ticker": ticker,
        "acc_xgboost": acc,
        "recomendacao_xgb": "BUY" if ultima_xgb == 1 else "SELL",
        "recomendacao_ma": "BUY" if grupo["signal_ma"].iloc[-1] == 1 else "SELL"
    })
📌 Célula 7 — Resultado final
final_df = pd.DataFrame(resultados)

display(final_df.sort_values("acc_xgboost", ascending=False))
📌 Célula 8 — SUMÁRIO FINAL (o mais importante)
summary = final_df.copy()

summary["concordancia"] = np.where(
    summary["recomendacao_xgb"] == summary["recomendacao_ma"],
    "CONVERGENTE",
    "DIVERGENTE"
)

display(summary)
📌 Célula 9 — Ranking de qualidade
print("\n===== RANKING XGBOOST =====")
print(final_df.sort_values("acc_xgboost", ascending=False))
📌 Célula 10 — Insight executivo
buy_count = (summary["recomendacao_xgb"] == "BUY").sum()
sell_count = (summary["recomendacao_xgb"] == "SELL").sum()

print("\n===== SUMÁRIO EXECUTIVO =====")
print("BUY (XGB):", buy_count)
print("SELL (XGB):", sell_count)
print("Concordância MA vs XGB:", (summary["concordancia"] == "CONVERGENTE").mean())
📊 O que esse notebook entrega

Você agora tem:

ticker	MA	XGBoost	concordância
PETR4.SA	BUY	SELL	divergente
VALE3.SA	BUY	BUY	convergente
🧠 O que você construiu no projeto inteiro

Agora seu sistema completo é:

Pipeline (dados)
→ Forecast (Prophet)
→ Sinais (MA)
→ ML (XGBoost)
→ Backtest
→ Risco
→ Carteira
→ Comparação de modelos

# COMMAND ----------

Visão geral
Gold (close)
   ↓
Features (lags + médias móveis)
   ↓
Modelo 1: Cross MA
Modelo 2: XGBoost
   ↓
Recomendação final
📦 NOTEBOOK COMPLETO
📌 Célula 1 — Imports
import pandas as pd
import numpy as np

from xgboost import XGBClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score
📌 Célula 2 — Carregar dados
df = spark.table("workspace.default.gold_cotacoes").toPandas()

df["data_pregao"] = pd.to_datetime(df["data_pregao"])
df = df.sort_values(["ticker", "data_pregao"])
📌 Célula 3 — Criar features
df["retorno"] = df.groupby("ticker")["close"].pct_change()

df["ma10"] = df.groupby("ticker")["close"].transform(lambda x: x.rolling(10).mean())
df["ma50"] = df.groupby("ticker")["close"].transform(lambda x: x.rolling(50).mean())

df["lag1"] = df.groupby("ticker")["close"].shift(1)
df["lag2"] = df.groupby("ticker")["close"].shift(2)

df["target"] = (df["close"].shift(-1) > df["close"]).astype(int)
📌 Célula 4 — Remover nulos
df = df.dropna()
📊 ESTRATÉGIA 1 — MÉDIAS MÓVEIS
📌 Célula 5 — Sinal MA
df["signal_ma"] = np.where(df["ma10"] > df["ma50"], 1, -1)
🤖 ESTRATÉGIA 2 — XGBOOST
📌 Célula 6 — Treino por ticker
features = ["ma10", "ma50", "lag1", "lag2"]

resultados = []

for ticker, grupo in df.groupby("ticker"):

    X = grupo[features]
    y = grupo["target"]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, shuffle=False, test_size=0.2
    )

    model = XGBClassifier(
        n_estimators=100,
        max_depth=3,
        learning_rate=0.1,
        eval_metric="logloss"
    )

    model.fit(X_train, y_train)

    pred = model.predict(X_test)

    acc = accuracy_score(y_test, pred)

    grupo["pred_xgb"] = model.predict(X)

    # última recomendação
    ultima_xgb = grupo["pred_xgb"].iloc[-1]

    resultados.append({
        "ticker": ticker,
        "acc_xgboost": acc,
        "recomendacao_xgb": "BUY" if ultima_xgb == 1 else "SELL",
        "recomendacao_ma": "BUY" if grupo["signal_ma"].iloc[-1] == 1 else "SELL"
    })
📌 Célula 7 — Resultado final
final_df = pd.DataFrame(resultados)

display(final_df.sort_values("acc_xgboost", ascending=False))
📌 Célula 8 — SUMÁRIO FINAL (o mais importante)
summary = final_df.copy()

summary["concordancia"] = np.where(
    summary["recomendacao_xgb"] == summary["recomendacao_ma"],
    "CONVERGENTE",
    "DIVERGENTE"
)

display(summary)
📌 Célula 9 — Ranking de qualidade
print("\n===== RANKING XGBOOST =====")
print(final_df.sort_values("acc_xgboost", ascending=False))
📌 Célula 10 — Insight executivo
buy_count = (summary["recomendacao_xgb"] == "BUY").sum()
sell_count = (summary["recomendacao_xgb"] == "SELL").sum()

print("\n===== SUMÁRIO EXECUTIVO =====")
print("BUY (XGB):", buy_count)
print("SELL (XGB):", sell_count)
print("Concordância MA vs XGB:", (summary["concordancia"] == "CONVERGENTE").mean())
📊 O que esse notebook entrega

Você agora tem:

ticker	MA	XGBoost	concordância
PETR4.SA	BUY	SELL	divergente
VALE3.SA	BUY	BUY	convergente
🧠 O que você construiu no projeto inteiro

Agora seu sistema completo é:

Pipeline (dados)
→ Forecast (Prophet)
→ Sinais (MA)
→ ML (XGBoost)
→ Backtest
→ Risco
→ Carteira
→ Comparação de modelos
