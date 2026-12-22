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

# # 06 — Churn Prediction
# ## Customer Analytics & Churn Prediction
# 
# ---
# 
# ### 🇧🇷 Português
# 
# **Objetivo**
# 
# Desenvolver e avaliar um modelo de Machine Learning para
# estimar a probabilidade de cancelamento de clientes.
# 
# **Algoritmo**
# 
# Regressão Logística — Classificação binária.
# 
# **Fonte de dados**
# 
# - Lakehouse: `lh_customer_churn`
# - Treinamento: `Files/ml/train`
# - Teste: `Files/ml/test`
# 
# **Dados preparados**
# 
# | Indicador | Quantidade |
# |---|---:|
# | Clientes de treinamento | 5.698 |
# | Clientes de teste | 1.345 |
# | Variáveis originais selecionadas | 8 |
# | Dimensão do vetor de atributos | 20 |
# 
# **Principais atividades**
# 
# - Treinar o modelo de Regressão Logística.
# - Estimar probabilidades de cancelamento.
# - Construir a matriz de confusão.
# - Avaliar acurácia, precisão, recall, F1-Score e ROC-AUC.
# - Interpretar os resultados.
# - Registrar o modelo com MLflow.
# - Armazenar as previsões para análise.
# 
# **Pergunta de negócio**
# 
# É possível identificar clientes com maior risco de
# cancelamento utilizando suas características contratuais,
# financeiras e de serviços?
# 
# ---
# 
# ### 🇺🇸 English
# 
# **Objective**
# 
# Develop and evaluate a Machine Learning model to estimate
# customer churn probability.
# 
# **Algorithm**
# 
# Logistic Regression — Binary Classification.
# 
# **Data Source**
# 
# - Lakehouse: `lh_customer_churn`
# - Training: `Files/ml/train`
# - Testing: `Files/ml/test`
# 
# **Prepared Data**
# 
# | Indicator | Count |
# |---|---:|
# | Training customers | 5,698 |
# | Test customers | 1,345 |
# | Selected original features | 8 |
# | Feature vector dimension | 20 |
# 
# **Key Activities**
# 
# - Train a Logistic Regression model.
# - Estimate churn probabilities.
# - Build a confusion matrix.
# - Evaluate accuracy, precision, recall, F1-Score and ROC-AUC.
# - Interpret model performance.
# - Log the model using MLflow.
# - Store predictions for further analysis.
# 
# **Business Question**
# 
# Can we identify customers with a higher risk of churn
# using their contractual, financial and service-related
# characteristics?
# 
# ---
# 
# **Author:** André Lutes Galvão  
# **Platform:** Microsoft Fabric  
# **Framework:** PySpark ML  
# **Stage:** Machine Learning — Churn Prediction


# CELL ********************

# ============================================================
# 02 — Carregamento dos dados | Load prepared datasets
# ============================================================

# Importar funções | Import functions
from pyspark.sql import functions as F

# Carregar dados de treinamento | Load training data
df_train = spark.read.parquet("Files/ml/train")

# Carregar dados de teste | Load test data
df_test = spark.read.parquet("Files/ml/test")

# Verificar registros | Check record counts
print(f"Registros de treino: {df_train.count()}")
print(f"Registros de teste: {df_test.count()}")

# Verificar estrutura | Check schema
df_train.printSchema()

# Visualizar amostra | Preview sample
display(df_train.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 03 — Treinamento do modelo | Model training
# ============================================================

# Importar algoritmo | Import algorithm
from pyspark.ml.classification import LogisticRegression

# Configurar modelo | Configure model
lr = LogisticRegression(
    featuresCol="features",
    labelCol="label",
    predictionCol="prediction",
    probabilityCol="probability",
    maxIter=100,
    regParam=0.01,
    elasticNetParam=0.0,
    threshold=0.5
)

# Treinar modelo | Train model
lr_model = lr.fit(df_train)

# Exibir informações | Display training information
print("Modelo treinado com sucesso!")
print(f"Algoritmo: Regressão Logística")
print(f"Número de atributos: {lr_model.numFeatures}")
print(f"Número de classes: {lr_model.numClasses}")
print(f"Iterações realizadas: {lr_model.summary.totalIterations}")
print(f"Threshold: {lr_model.getThreshold()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 04 — Geração de previsões | Generate predictions
# ============================================================

from pyspark.ml.functions import vector_to_array

# Aplicar modelo aos dados de teste
# Apply model to test data
df_predictions = lr_model.transform(df_test)

# Extrair probabilidade de cancelamento
# Extract churn probability
df_predictions = df_predictions.withColumn(
    "churn_probability",
    vector_to_array("probability")[1]
)

# Converter probabilidade em percentual
# Convert probability to percentage
df_predictions = df_predictions.withColumn(
    "churn_probability_pct",
    F.round(F.col("churn_probability") * 100, 2)
)

# Verificar quantidade de previsões
# Check prediction count
print(f"Total de previsões: {df_predictions.count()}")

# Visualizar resultados | Preview results
display(
    df_predictions.select(
        "customer_id",
        "label",
        "prediction",
        "churn_probability_pct"
    ).limit(10)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 05 — Matriz de confusão | Confusion matrix
# ============================================================

# Construir matriz de confusão
# Build confusion matrix

df_confusion_matrix = (
    df_predictions
    .select(
        F.col("label").cast("int").alias("actual"),
        F.col("prediction").cast("int").alias("predicted")
    )
    .groupBy("actual")
    .pivot("predicted", [0, 1])
    .count()
    .fillna(0)
    .orderBy("actual")
    .withColumnRenamed("0", "predicted_0")
    .withColumnRenamed("1", "predicted_1")
)

# Exibir matriz de confusão | Display confusion matrix
display(df_confusion_matrix)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 06 — Métricas de desempenho | Model evaluation metrics
# ============================================================

from pyspark.ml.evaluation import BinaryClassificationEvaluator

# Recuperar matriz de confusão | Retrieve confusion matrix
matrix = df_confusion_matrix.orderBy("actual").collect()

# Extrair valores | Extract values
tn = matrix[0]["predicted_0"]
fp = matrix[0]["predicted_1"]
fn = matrix[1]["predicted_0"]
tp = matrix[1]["predicted_1"]

# Calcular métricas | Calculate metrics
accuracy = (tp + tn) / (tp + tn + fp + fn)

precision = tp / (tp + fp) if (tp + fp) else 0.0

recall = tp / (tp + fn) if (tp + fn) else 0.0

f1_score = (
    2 * precision * recall / (precision + recall)
    if (precision + recall) else 0.0
)

# Calcular ROC-AUC | Calculate ROC-AUC
evaluator = BinaryClassificationEvaluator(
    labelCol="label",
    rawPredictionCol="rawPrediction",
    metricName="areaUnderROC"
)

roc_auc = evaluator.evaluate(df_predictions)

# Exibir resultados | Display results
print("===== MODEL PERFORMANCE =====")
print(f"Accuracy:  {accuracy:.2%}")
print(f"Precision: {precision:.2%}")
print(f"Recall:    {recall:.2%}")
print(f"F1-Score:  {f1_score:.2%}")
print(f"ROC-AUC:   {roc_auc:.4f}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 07 — Comparação de limites | Threshold comparison
# ============================================================

# Separar treino e validação | Split training and validation
df_fit, df_validation = df_train.randomSplit(
    [0.8, 0.2],
    seed=42
)

# Treinar modelo auxiliar | Train validation model
validation_model = lr.fit(df_fit)

# Gerar probabilidades | Generate probabilities
df_validation_predictions = (
    validation_model.transform(df_validation)
    .withColumn(
        "churn_probability",
        vector_to_array("probability")[1]
    )
)

# Definir limites | Define thresholds
thresholds = [0.30, 0.40, 0.50]

results = []

# Avaliar cada limite | Evaluate each threshold
for threshold in thresholds:

    df_temp = df_validation_predictions.withColumn(
        "prediction_temp",
        F.when(
            F.col("churn_probability") > threshold, 1
        ).otherwise(0)
    )

    # Calcular classificações | Calculate classifications
    metrics = df_temp.agg(
        F.sum(
            F.when(
                (F.col("label") == 1) &
                (F.col("prediction_temp") == 1), 1
            ).otherwise(0)
        ).alias("tp"),

        F.sum(
            F.when(
                (F.col("label") == 0) &
                (F.col("prediction_temp") == 1), 1
            ).otherwise(0)
        ).alias("fp"),

        F.sum(
            F.when(
                (F.col("label") == 1) &
                (F.col("prediction_temp") == 0), 1
            ).otherwise(0)
        ).alias("fn")
    ).first()

    tp_val = metrics["tp"]
    fp_val = metrics["fp"]
    fn_val = metrics["fn"]

    # Calcular métricas | Calculate metrics
    precision_val = (
        tp_val / (tp_val + fp_val)
        if (tp_val + fp_val) else 0.0
    )

    recall_val = (
        tp_val / (tp_val + fn_val)
        if (tp_val + fn_val) else 0.0
    )

    f1_val = (
        2 * precision_val * recall_val /
        (precision_val + recall_val)
        if (precision_val + recall_val) else 0.0
    )

    # Armazenar resultados | Store results
    results.append((
        threshold,
        round(precision_val * 100, 2),
        round(recall_val * 100, 2),
        round(f1_val * 100, 2),
        tp_val,
        fp_val,
        fn_val
    ))

# Criar tabela comparativa | Create comparison table
df_threshold_results = spark.createDataFrame(
    results,
    [
        "threshold",
        "precision_pct",
        "recall_pct",
        "f1_score_pct",
        "true_positives",
        "false_positives",
        "false_negatives"
    ]
)

# Exibir resultados | Display results
display(df_threshold_results.orderBy("threshold"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 08 — Model Performance and Threshold Analysis
# 
# ### 🇧🇷 Português
# 
# #### Desempenho do modelo original — Conjunto de teste
# 
# | Métrica | Resultado |
# |---|---:|
# | Accuracy | 79,63% |
# | Precision | 66,78% |
# | Recall | 51,22% |
# | F1-Score | 57,98% |
# | ROC-AUC | 0,8390 |
# 
# O modelo apresentou boa capacidade de discriminação,
# com oportunidade de melhoria na identificação de
# clientes que cancelam seus serviços.
# 
# #### Comparação exploratória — Conjunto de validação
# 
# | Threshold | Precision | Recall | F1-Score |
# |---|---:|---:|---:|
# | 0,30 | 53,88% | 78,42% | 63,88% |
# | 0,40 | 62,77% | 69,86% | 66,13% |
# | 0,50 | 69,57% | 54,79% | 61,30% |
# 
# O threshold de 0,40 apresentou o maior F1-Score entre
# os limites avaliados, sendo recomendado como candidato
# para uma estratégia equilibrada de retenção.
# 
# A escolha definitiva depende dos custos operacionais
# e dos objetivos comerciais da empresa.
# 
# ---
# 
# ### 🇺🇸 English
# 
# #### Original Model Performance — Test Dataset
# 
# | Metric | Result |
# |---|---:|
# | Accuracy | 79.63% |
# | Precision | 66.78% |
# | Recall | 51.22% |
# | F1-Score | 57.98% |
# | ROC-AUC | 0.8390 |
# 
# The model demonstrated good discrimination, with room
# for improvement in identifying customers who churn.
# 
# #### Exploratory Comparison — Validation Dataset
# 
# | Threshold | Precision | Recall | F1-Score |
# |---|---:|---:|---:|
# | 0.30 | 53.88% | 78.42% | 63.88% |
# | 0.40 | 62.77% | 69.86% | 66.13% |
# | 0.50 | 69.57% | 54.79% | 61.30% |
# 
# The 0.40 threshold achieved the highest F1-Score among
# the evaluated thresholds and is a suitable candidate
# for a balanced customer retention strategy.
# 
# The final decision depends on operational costs
# and business objectives.


# CELL ********************

# ============================================================
# 09 — Registro do modelo | MLflow model registration
# ============================================================

import mlflow
import mlflow.spark

# Definir nomes | Define names
experiment_name = "customer_churn_experiment"
model_name = "customer_churn_logistic_regression"

# Configurar experimento | Set experiment
mlflow.set_experiment(experiment_name)

# Iniciar registro | Start tracking run
with mlflow.start_run(run_name="Logistic_Regression_Baseline") as run:

    # Registrar parâmetros | Log parameters
    mlflow.log_params({
        "algorithm": "Logistic Regression",
        "max_iter": lr_model.getMaxIter(),
        "reg_param": lr_model.getRegParam(),
        "elastic_net_param": lr_model.getElasticNetParam(),
        "threshold": lr_model.getThreshold(),
        "num_features": lr_model.numFeatures
    })

    # Registrar métricas | Log metrics
    mlflow.log_metrics({
        "accuracy": accuracy,
        "precision": precision,
        "recall": recall,
        "f1_score": f1_score,
        "roc_auc": roc_auc
    })

    # Salvar e registrar modelo | Save and register model
    mlflow.spark.log_model(
        spark_model=lr_model,
        artifact_path="model",
        registered_model_name=model_name
    )

    # Recuperar identificador | Retrieve run ID
    run_id = run.info.run_id

# Confirmar registro | Confirm registration
print("Modelo registrado com sucesso!")
print(f"Experimento: {experiment_name}")
print(f"Modelo: {model_name}")
print(f"Run ID: {run_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 10 — Recuperação do modelo | Load registered model
# ============================================================

import mlflow
import mlflow.spark

from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array

# Definir modelo e versão | Define model and version
model_name = "customer_churn_logistic_regression"
model_version = 1

model_uri = f"models:/{model_name}/{model_version}"

# Recuperar modelo registrado | Load registered model
loaded_model = mlflow.spark.load_model(model_uri)

# Recuperar dados de teste | Load test dataset
df_test = spark.read.parquet("Files/ml/test")

# Gerar previsões | Generate predictions
df_predictions = loaded_model.transform(df_test)

# Extrair probabilidades | Extract probabilities
df_predictions = (
    df_predictions
    .withColumn(
        "churn_probability",
        vector_to_array("probability")[1]
    )
    .withColumn(
        "churn_probability_pct",
        F.round(F.col("churn_probability") * 100, 2)
    )
)

# Validar resultados | Validate results
print("Modelo recuperado com sucesso!")
print(f"Modelo: {model_name}")
print(f"Versão: {model_version}")
print(f"Total de previsões: {df_predictions.count()}")

# Visualizar previsões | Preview predictions
display(
    df_predictions.select(
        "customer_id",
        "label",
        "prediction",
        "churn_probability_pct"
    ).limit(10)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 11 — Persistência das previsões | Save predictions
# ============================================================

# Recuperar o limite do classificador
# Retrieve classifier threshold
model_threshold = loaded_model.stages[-1].getThreshold()

# Preparar tabela de previsões | Prepare predictions table
df_gold_predictions = df_predictions.select(

    "customer_id",

    F.col("label").cast("int").alias("actual_churn"),

    F.col("prediction").cast("int").alias("predicted_churn"),

    "churn_probability",

    "churn_probability_pct",

    F.lit(model_version).alias("model_version"),

    F.lit(model_threshold).alias("threshold"),

    F.lit("Test").alias("dataset")
)

# Definir tabela de destino | Define target table
prediction_table = "gold.churn_predictions"

# Validar quantidade de registros | Validate record count
total_predictions = df_gold_predictions.count()

if total_predictions != 1345:
    raise ValueError("Quantidade inesperada de previsões.")

# Gravar tabela Delta | Save Delta table
(
    df_gold_predictions.write
    .format("delta")
    .mode("errorifexists")
    .saveAsTable(prediction_table)
)

# Confirmar gravação | Confirm successful write
print(f"Tabela criada com sucesso: {prediction_table}")
print(f"Total de previsões: {total_predictions}")
print(f"Total de colunas: {len(df_gold_predictions.columns)}")
print(f"Threshold utilizado: {model_threshold}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 13 — Machine Learning Results and Model Registration
# 
# ### 🇧🇷 Português
# 
# #### Objetivo
# 
# Desenvolver, avaliar e registrar um modelo de classificação
# para estimar a probabilidade de cancelamento de clientes
# no setor de telecomunicações.
# 
# #### Tecnologias utilizadas
# 
# - Microsoft Fabric
# - PySpark ML
# - MLflow
# - Delta Lake
# - Parquet
# 
# #### Modelo desenvolvido
# 
# | Configuração | Valor |
# |---|---|
# | Algoritmo | Regressão Logística |
# | Tipo de problema | Classificação binária |
# | Registros de treinamento | 5.698 |
# | Registros de teste | 1.345 |
# | Variáveis originais | 8 |
# | Dimensão do vetor | 20 |
# | Regularização | L2 |
# | RegParam | 0,01 |
# | Iterações realizadas | 20 |
# | Threshold | 0,50 |
# 
# #### Matriz de confusão
# 
# | Classificação | Quantidade |
# |---|---:|
# | Verdadeiros negativos | 882 |
# | Falsos positivos | 94 |
# | Falsos negativos | 180 |
# | Verdadeiros positivos | 189 |
# | Total | 1.345 |
# 
# #### Desempenho no conjunto de teste
# 
# | Métrica | Resultado |
# |---|---:|
# | Accuracy | 79,63% |
# | Precision | 66,78% |
# | Recall | 51,22% |
# | F1-Score | 57,98% |
# | ROC-AUC | 0,8390 |
# 
# O modelo apresentou boa capacidade de discriminação,
# identificando 189 dos 369 cancelamentos observados
# no conjunto de teste.
# 
# O recall representa a principal oportunidade de melhoria
# para estratégias de retenção de clientes.
# 
# #### Análise exploratória de thresholds
# 
# | Threshold | Precision | Recall | F1-Score |
# |---|---:|---:|---:|
# | 0,30 | 53,88% | 78,42% | 63,88% |
# | 0,40 | 62,77% | 69,86% | 66,13% |
# | 0,50 | 69,57% | 54,79% | 61,30% |
# 
# O threshold de 0,40 apresentou o maior F1-Score
# na comparação exploratória realizada sobre uma parcela
# dos dados de treinamento destinada à validação.
# 
# A definição do limite operacional depende dos custos
# das ações de retenção e dos objetivos comerciais.
# 
# O modelo registrado preserva o threshold original de 0,50.
# 
# #### Gerenciamento do modelo — MLflow
# 
# | Componente | Identificação |
# |---|---|
# | Experimento | customer_churn_experiment |
# | Execução | Logistic_Regression_Baseline |
# | Modelo | customer_churn_logistic_regression |
# | Versão | 1 |
# 
# Foram registrados os parâmetros, as métricas e o modelo
# treinado utilizando MLflow.
# 
# A recuperação do modelo registrado foi executada com
# sucesso em uma nova sessão Spark, permitindo gerar
# previsões sem repetir o treinamento.
# 
# #### Persistência das previsões
# 
# - Lakehouse: `lh_customer_churn`
# - Tabela: `gold.churn_predictions`
# - Formato: Delta
# - Registros: 1.345
# - Colunas: 8
# 
# As previsões foram armazenadas para posterior análise
# e visualização no Power BI.
# 
# #### Limitações e considerações
# 
# - As previsões correspondem ao conjunto histórico de teste.
# - O modelo registrado recebe vetores previamente preparados.
# - Os transformadores categóricos permanecem separados
#   do modelo registrado.
# - O registro foi realizado sem assinatura de entrada e saída.
# - O impacto financeiro das ações de retenção não foi avaliado.
# 
# #### Conclusão
# 
# O projeto demonstrou a aplicação de Machine Learning
# na identificação de clientes com risco de cancelamento,
# integrando preparação de dados, treinamento, avaliação,
# gerenciamento de modelos e persistência de previsões
# no Microsoft Fabric.
# 
# ---
# 
# ### 🇺🇸 English
# 
# #### Objective
# 
# Develop, evaluate and register a classification model
# to estimate customer churn probability in the
# telecommunications industry.
# 
# #### Technologies
# 
# - Microsoft Fabric
# - PySpark ML
# - MLflow
# - Delta Lake
# - Parquet
# 
# #### Model Configuration
# 
# | Configuration | Value |
# |---|---|
# | Algorithm | Logistic Regression |
# | Problem type | Binary classification |
# | Training records | 5,698 |
# | Test records | 1,345 |
# | Original features | 8 |
# | Feature vector dimension | 20 |
# | Regularization | L2 |
# | RegParam | 0.01 |
# | Training iterations | 20 |
# | Threshold | 0.50 |
# 
# #### Confusion Matrix
# 
# | Classification | Count |
# |---|---:|
# | True negatives | 882 |
# | False positives | 94 |
# | False negatives | 180 |
# | True positives | 189 |
# | Total | 1,345 |
# 
# #### Test Dataset Performance
# 
# | Metric | Result |
# |---|---:|
# | Accuracy | 79.63% |
# | Precision | 66.78% |
# | Recall | 51.22% |
# | F1-Score | 57.98% |
# | ROC-AUC | 0.8390 |
# 
# The model demonstrated good discrimination,
# identifying 189 out of 369 observed churn events
# in the test dataset.
# 
# Recall represents the main opportunity for improvement
# in customer retention strategies.
# 
# #### Exploratory Threshold Analysis
# 
# | Threshold | Precision | Recall | F1-Score |
# |---|---:|---:|---:|
# | 0.30 | 53.88% | 78.42% | 63.88% |
# | 0.40 | 62.77% | 69.86% | 66.13% |
# | 0.50 | 69.57% | 54.79% | 61.30% |
# 
# The 0.40 threshold achieved the highest F1-Score
# in the exploratory comparison using a validation
# subset of the training data.
# 
# The operational threshold depends on customer
# retention costs and business objectives.
# 
# The registered model retains the original 0.50 threshold.
# 
# #### Model Management — MLflow
# 
# | Component | Identification |
# |---|---|
# | Experiment | customer_churn_experiment |
# | Run | Logistic_Regression_Baseline |
# | Model | customer_churn_logistic_regression |
# | Version | 1 |
# 
# Model parameters, evaluation metrics and the trained
# model were logged using MLflow.
# 
# The registered model was successfully loaded in a new
# Spark session and used to generate predictions
# without retraining.
# 
# #### Prediction Storage
# 
# - Lakehouse: `lh_customer_churn`
# - Table: `gold.churn_predictions`
# - Format: Delta
# - Records: 1,345
# - Columns: 8
# 
# Predictions were stored for subsequent analysis
# and visualization in Power BI.
# 
# #### Limitations and Considerations
# 
# - Predictions correspond to the historical test dataset.
# - The registered model requires preprocessed feature vectors.
# - Categorical transformers remain separate from
#   the registered model.
# - The model was registered without an input/output signature.
# - The financial impact of retention actions was not evaluated.
# 
# #### Conclusion
# 
# This project demonstrated the application of Machine Learning
# to customer churn prediction, integrating data preparation,
# model training, evaluation, model management and prediction
# storage within Microsoft Fabric.
# 
# ---
# 
# **Author:** André Lutes Galvão  
# **Project:** Customer Analytics & Churn Prediction  
# **Platform:** Microsoft Fabric  
# **Development date:** 2026-12-22  
# **Stage:** Machine Learning


# CELL ********************

# ============================================================
# 12 — Validação final das previsões | Final validation
# ============================================================

from pyspark.sql import functions as F

# Ler tabela Gold | Read Gold table
df_final = spark.table("gold.churn_predictions")

# Validar quantidade de colunas | Validate column count
print(f"Total de colunas: {len(df_final.columns)}")

# Consolidar indicadores | Consolidate indicators
df_final_validation = df_final.agg(

    F.count("*").alias("total_records"),

    F.countDistinct("customer_id").alias("unique_customers"),

    F.sum("actual_churn").alias("actual_churn"),

    F.sum("predicted_churn").alias("predicted_churn"),

    F.sum(
        F.when(
            F.col("actual_churn") == F.col("predicted_churn"),
            1
        ).otherwise(0)
    ).alias("correct_predictions"),

    F.round(
        F.avg(
            F.when(
                F.col("actual_churn") == F.col("predicted_churn"),
                1
            ).otherwise(0)
        ) * 100,
        2
    ).alias("accuracy_pct")
)

# Exibir indicadores | Display indicators
display(df_final_validation)

# Validar versão e threshold | Validate version and threshold
display(
    df_final.groupBy(
        "model_version",
        "threshold",
        "dataset"
    ).count()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
