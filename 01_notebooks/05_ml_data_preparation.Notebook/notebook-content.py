# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "597acf44-ad01-43fa-978c-64435ff57365",
# META       "default_lakehouse_name": "lh_customer_churn",
# META       "default_lakehouse_workspace_id": "b8f1ea28-0d19-4ae5-81cc-7b3ad1c5cea1",
# META       "known_lakehouses": [
# META         {
# META           "id": "597acf44-ad01-43fa-978c-64435ff57365"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 05 — Machine Learning Data Preparation
# ## Customer Analytics & Churn Prediction
# 
# ---
# 
# ### 🇧🇷 Português
# 
# **Objetivo**
# 
# Preparar os dados dos clientes para o treinamento de um
# modelo de Machine Learning destinado à previsão de churn.
# 
# **Fonte de dados**
# 
# - Lakehouse: `lh_customer_churn`
# - Tabela: `gold.customer_analytics`
# 
# **Tipo de problema**
# 
# Aprendizado supervisionado — Classificação binária.
# 
# **Variável alvo (Target)**
# 
# - 0 — Cliente que não cancelou.
# - 1 — Cliente que cancelou.
# 
# **Principais atividades**
# 
# - Selecionar variáveis explicativas (Features).
# - Preparar a variável alvo (Target).
# - Separar dados de treino e teste.
# - Transformar variáveis categóricas.
# - Validar os dados preparados.
# 
# **Pergunta de negócio**
# 
# Quais clientes apresentam maior probabilidade de
# cancelar seus serviços?
# 
# ---
# 
# ### 🇺🇸 English
# 
# **Objective**
# 
# Prepare customer data to train a Machine Learning model
# for customer churn prediction.
# 
# **Data Source**
# 
# - Lakehouse: `lh_customer_churn`
# - Table: `gold.customer_analytics`
# 
# **Problem Type**
# 
# Supervised Learning — Binary Classification.
# 
# **Target Variable**
# 
# - 0 — Customer retained.
# - 1 — Customer churned.
# 
# **Key Activities**
# 
# - Select predictive features.
# - Prepare the target variable.
# - Split data into training and test sets.
# - Transform categorical variables.
# - Validate the prepared datasets.
# 
# **Business Question**
# 
# Which customers are more likely to cancel their services?
# 
# ---
# 
# **Author:** André Lutes Galvão  
# **Platform:** Microsoft Fabric  
# **Stage:** Machine Learning Data Preparation


# CELL ********************

# ============================================================
# 02 — Leitura dos dados | Load customer data
# ============================================================

# Importar funções | Import functions
from pyspark.sql import functions as F

# Carregar tabela Gold | Load Gold table
df_ml = spark.table("gold.customer_analytics")

# Verificar dimensões | Check dataset dimensions
print(f"Total de registros: {df_ml.count()}")
print(f"Total de colunas: {len(df_ml.columns)}")

# Visualizar estrutura | Display schema
df_ml.printSchema()

# Visualizar amostra | Preview sample
display(df_ml.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 03 — Preparação da variável alvo | Target preparation
# ============================================================

# Converter churn em variável numérica
# Convert churn into a numerical target

df_ml = df_ml.withColumn(
    "label",
    F.when(F.col("churn") == "Yes", 1.0)
     .when(F.col("churn") == "No", 0.0)
     .otherwise(None)
)

# Validar a conversão | Validate target conversion
display(
    df_ml.groupBy("churn", "label")
    .count()
    .orderBy("label")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 04 — Seleção de variáveis | Feature selection
# ============================================================

# Variáveis numéricas | Numerical features
numeric_cols = [
    "tenure",
    "monthly_charges"
]

# Variáveis categóricas | Categorical features
categorical_cols = [
    "contract",
    "internet_service",
    "online_security",
    "tech_support",
    "payment_method",
    "paperless_billing"
]

# Combinar variáveis | Combine features
feature_cols = numeric_cols + categorical_cols

# Selecionar dados para modelagem | Select modeling data
df_model = df_ml.select(
    "customer_id",
    *feature_cols,
    "label"
)

# Verificar estrutura | Check structure
print(f"Variáveis numéricas: {len(numeric_cols)}")
print(f"Variáveis categóricas: {len(categorical_cols)}")
print(f"Total de features: {len(feature_cols)}")
print(f"Total de colunas: {len(df_model.columns)}")

# Visualizar amostra | Preview sample
display(df_model.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 05 — Separação treino e teste | Train-test split
# ============================================================

# Dividir os dados | Split the dataset
df_train, df_test = df_model.randomSplit(
    [0.8, 0.2],
    seed=42
)

# Contabilizar registros | Count records
train_count = df_train.count()
test_count = df_test.count()

# Exibir resultados | Display results
print(f"Registros de treino: {train_count}")
print(f"Registros de teste: {test_count}")
print(f"Total de registros: {train_count + test_count}")

# Verificar distribuição do churn | Check churn distribution
print("Churn - Treino")
display(df_train.groupBy("label").count().orderBy("label"))

print("Churn - Teste")
display(df_test.groupBy("label").count().orderBy("label"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 05 — Separação treino e teste | Train-test split
# ============================================================

# Dividir os dados | Split the dataset
df_train, df_test = df_model.randomSplit(
    [0.8, 0.2],
    seed=42
)

# Contabilizar registros | Count records
train_count = df_train.count()
test_count = df_test.count()

# Exibir resultados | Display results
print(f"Registros de treino: {train_count}")
print(f"Registros de teste: {test_count}")
print(f"Total de registros: {train_count + test_count}")

# Verificar distribuição do churn | Check churn distribution
print("Churn - Treino")
display(df_train.groupBy("label").count().orderBy("label"))

print("Churn - Teste")
display(df_test.groupBy("label").count().orderBy("label"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 06 — Indexação de categorias | Categorical indexing
# ============================================================

from pyspark.ml.feature import StringIndexer

# Criar nomes das colunas indexadas
# Create indexed column names
indexed_cols = [
    col + "_index" for col in categorical_cols
]

# Configurar o indexador | Configure indexer
indexer = StringIndexer(
    inputCols=categorical_cols,
    outputCols=indexed_cols,
    handleInvalid="keep"
)

# Ajustar somente nos dados de treino
# Fit only on training data
indexer_model = indexer.fit(df_train)

# Transformar treino e teste | Transform train and test
df_train_indexed = indexer_model.transform(df_train)
df_test_indexed = indexer_model.transform(df_test)

# Visualizar resultados | Preview results
display(
    df_train_indexed.select(
        "contract",
        "contract_index",
        "internet_service",
        "internet_service_index",
        "payment_method",
        "payment_method_index"
    ).limit(10)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 07 — Codificação categórica | One-Hot Encoding
# ============================================================

from pyspark.ml.feature import OneHotEncoder

# Criar nomes das colunas codificadas
# Create encoded column names
encoded_cols = [
    col + "_encoded" for col in categorical_cols
]

# Configurar o codificador | Configure encoder
encoder = OneHotEncoder(
    inputCols=indexed_cols,
    outputCols=encoded_cols,
    dropLast=True
)

# Ajustar somente nos dados de treino
# Fit only on training data
encoder_model = encoder.fit(df_train_indexed)

# Transformar treino e teste | Transform train and test
df_train_encoded = encoder_model.transform(df_train_indexed)
df_test_encoded = encoder_model.transform(df_test_indexed)

# Visualizar resultados | Preview results
display(
    df_train_encoded.select(
        "contract",
        "contract_index",
        "contract_encoded"
    ).limit(10)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 08 — Construção do vetor de atributos | Feature assembly
# ============================================================

from pyspark.ml.feature import VectorAssembler

# Combinar colunas numéricas e codificadas
# Combine numerical and encoded columns
assembler_cols = numeric_cols + encoded_cols

# Configurar o VectorAssembler
# Configure VectorAssembler
assembler = VectorAssembler(
    inputCols=assembler_cols,
    outputCol="features"
)

# Preparar dados de treino | Prepare training data
df_train_final = assembler.transform(
    df_train_encoded
).select(
    "customer_id",
    "features",
    "label"
)

# Preparar dados de teste | Prepare test data
df_test_final = assembler.transform(
    df_test_encoded
).select(
    "customer_id",
    "features",
    "label"
)

# Verificar dimensão do vetor | Check vector size
vector_size = df_train_final.select("features").first()[0].size

print(f"Dimensão do vetor de features: {vector_size}")

# Visualizar resultados | Preview results
display(df_train_final.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 09 — Validação final | Final data validation
# ============================================================

from pyspark.ml.functions import vector_to_array

# Identificar conjuntos | Identify datasets
df_validation = (
    df_train_final.withColumn("dataset", F.lit("Train"))
    .unionByName(
        df_test_final.withColumn("dataset", F.lit("Test"))
    )
)

# Verificar dimensão dos vetores | Check vector dimensions
df_validation = df_validation.withColumn(
    "vector_size",
    F.size(vector_to_array("features"))
)

# Consolidar validações | Consolidate validations
df_summary = (
    df_validation
    .groupBy("dataset", "vector_size")
    .agg(
        F.count("*").alias("total_records"),
        F.countDistinct("customer_id").alias("unique_customers"),
        F.sum("label").alias("total_churned"),
        F.round(F.avg("label") * 100, 2).alias("churn_rate_pct")
    )
    .orderBy("dataset")
)

# Exibir resultados | Display results
display(df_summary)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 10 — Persistência dos dados | Save prepared datasets
# ============================================================

# Definir caminhos | Define paths
train_path = "Files/ml/train"
test_path = "Files/ml/test"

# Verificar sobreposição de clientes
# Check for overlapping customers
overlap = (
    df_train_final.select("customer_id")
    .intersect(df_test_final.select("customer_id"))
    .count()
)

if overlap > 0:
    raise ValueError("Existem clientes em treino e teste.")

# Impedir gravação vazia | Prevent empty writes
if df_train_final.isEmpty() or df_test_final.isEmpty():
    raise ValueError("Conjunto de dados vazio.")

# Salvar dados de treino | Save training data
df_train_final.write.mode("overwrite").parquet(train_path)

# Salvar dados de teste | Save test data
df_test_final.write.mode("overwrite").parquet(test_path)

# Confirmar gravação | Confirm successful write
print(f"Clientes em comum: {overlap}")
print(f"Treino salvo em: {train_path}")
print(f"Teste salvo em: {test_path}")
print("Gravação concluída com sucesso!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 11 — Validação dos arquivos Parquet | Parquet validation
# ============================================================

# Ler arquivos gravados | Read saved files
train_saved = spark.read.parquet("Files/ml/train")
test_saved = spark.read.parquet("Files/ml/test")

# Verificar registros | Check record counts
print(f"Registros de treino: {train_saved.count()}")
print(f"Registros de teste: {test_saved.count()}")

# Verificar dimensões dos vetores | Check vector dimensions
print(
    "Dimensões - Treino:",
    train_saved.select("features").first()[0].size
)

print(
    "Dimensões - Teste:",
    test_saved.select("features").first()[0].size
)

# Verificar estrutura | Check schema
train_saved.printSchema()

# Visualizar amostra | Preview sample
display(train_saved.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 12 — Machine Learning Data Preparation Completed
# 
# ### 🇧🇷 Português
# 
# A preparação dos dados para Machine Learning foi concluída
# utilizando PySpark ML no Microsoft Fabric.
# 
# #### Transformações realizadas
# 
# - Seleção de oito variáveis explicativas.
# - Codificação binária da variável alvo.
# - Separação entre treinamento e teste.
# - Indexação de categorias com StringIndexer.
# - Codificação com OneHotEncoder.
# - Construção dos vetores com VectorAssembler.
# - Persistência dos conjuntos em formato Parquet.
# 
# Os transformadores categóricos foram ajustados exclusivamente
# nos dados de treinamento para evitar vazamento de informações.
# 
# #### Resultados
# 
# | Indicador | Treino | Teste |
# |---|---:|---:|
# | Clientes | 5.698 | 1.345 |
# | Cancelamentos | 1.500 | 369 |
# | Taxa de churn | 26,33% | 27,43% |
# | Dimensão dos vetores | 20 | 20 |
# 
# Nenhum cliente em comum entre treinamento e teste.
# 
# #### Arquivos gerados
# 
# - `Files/ml/train`
# - `Files/ml/test`
# 
# A leitura dos arquivos foi validada após a gravação.
# 
# Os dados estão preparados para o treinamento e a avaliação
# do modelo de classificação.
# 
# ---
# 
# ### 🇺🇸 English
# 
# Machine Learning data preparation was completed using
# PySpark ML in Microsoft Fabric.
# 
# #### Transformations performed
# 
# - Selection of eight predictive features.
# - Binary label encoding.
# - Training and test split.
# - Categorical indexing with StringIndexer.
# - One-hot encoding with OneHotEncoder.
# - Feature vector assembly with VectorAssembler.
# - Dataset persistence in Parquet format.
# 
# Categorical transformers were fitted exclusively on training
# data to prevent information leakage.
# 
# #### Results
# 
# | Indicator | Training | Test |
# |---|---:|---:|
# | Customers | 5,698 | 1,345 |
# | Churned customers | 1,500 | 369 |
# | Churn rate | 26.33% | 27.43% |
# | Feature vector dimension | 20 | 20 |
# 
# No overlapping customers between training and test sets.
# 
# #### Generated files
# 
# - `Files/ml/train`
# - `Files/ml/test`
# 
# The saved files were successfully read and validated.
# 
# The datasets are ready for classification model training
# and evaluation.
# 
# ---
# 
# **Status:** Completed  
# **Completion date:** 2026-12-21  
# **Author:** André Lutes Galvão

