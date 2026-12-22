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

# # 02 — Silver Transformations | Transformações da Camada Silver
# 
# ## Customer Analytics & Churn Prediction
# 
# **Platform / Plataforma:** Microsoft Fabric  
# **Lakehouse:** lh_customer_churn  
# **Language / Linguagem:** PySpark (Python)  
# **Architecture / Arquitetura:** Medallion  
# **Layer / Camada:** Silver  
# **Author / Autor:** André Lutes Galvão  
# 
# ---
# 
# ## PT-BR | Objetivo
# 
# Transformar os dados brutos da camada Bronze em um conjunto
# de dados estruturado, padronizado e validado, garantindo
# consistência, qualidade e rastreabilidade para as etapas
# de análise exploratória, Business Intelligence e Machine Learning.
# 
# ### Escopo
# 
# - Configurar os parâmetros de transformação.
# - Validar a disponibilidade da tabela Bronze.
# - Realizar a leitura dos dados em formato Delta Lake.
# - Avaliar a qualidade dos dados de origem.
# - Investigar os valores ausentes na coluna TotalCharges.
# - Padronizar os nomes das colunas utilizando snake_case.
# - Remover espaços desnecessários dos campos textuais.
# - Converter os tipos de dados.
# - Aplicar regras de negócio para o tratamento de valores ausentes.
# - Validar os domínios das variáveis categóricas.
# - Validar a integridade dos valores numéricos.
# - Verificar a unicidade dos identificadores de clientes.
# - Preservar a rastreabilidade da ingestão Bronze.
# - Adicionar metadados de transformação.
# - Persistir os dados tratados em formato Delta Lake.
# - Implementar controles de qualidade e reprocessamento.
# - Registrar os resultados da transformação para auditoria.
# 
# ### Fonte de dados
# 
# - Dataset: IBM Telco Customer Churn
# - Tabela de origem: `bronze.customers`
# - Formato: Delta Lake
# - Registros esperados: 7.043
# - Colunas de origem: 26
# - Colunas de negócio: 21
# - Colunas técnicas: 5
# - Granularidade: um registro por cliente
# 
# ### Tabela de destino
# 
# - `silver.customers`
# 
# ### Princípios de processamento
# 
# - Preservar os dados originais da camada Bronze.
# - Evitar a exclusão injustificada de registros.
# - Documentar as regras de transformação.
# - Garantir a consistência dos tipos de dados.
# - Manter a rastreabilidade entre as camadas.
# - Garantir a idempotência do processamento.
# 
# ---
# 
# ## EN | Objective
# 
# Transform raw data from the Bronze layer into a structured,
# standardized and validated dataset, ensuring consistency,
# quality and traceability for exploratory data analysis,
# Business Intelligence and Machine Learning.
# 
# ### Scope
# 
# - Configure transformation parameters.
# - Validate Bronze table availability.
# - Read Delta Lake data.
# - Assess source data quality.
# - Investigate missing values in the TotalCharges column.
# - Standardize column names using snake_case.
# - Remove unnecessary whitespace from text fields.
# - Convert data types.
# - Apply business rules for missing value treatment.
# - Validate categorical variable domains.
# - Validate numerical data integrity.
# - Verify customer identifier uniqueness.
# - Preserve Bronze ingestion traceability.
# - Add transformation metadata.
# - Persist transformed data in Delta Lake format.
# - Implement data quality and reprocessing controls.
# - Log transformation results for auditing.
# 
# ### Data Source
# 
# - Dataset: IBM Telco Customer Churn
# - Source table: `bronze.customers`
# - Format: Delta Lake
# - Expected records: 7,043
# - Source columns: 26
# - Business columns: 21
# - Technical columns: 5
# - Granularity: one record per customer
# 
# ### Target Table
# 
# - `silver.customers`
# 
# ### Processing Principles
# 
# - Preserve original Bronze layer data.
# - Avoid unjustified record deletion.
# - Document transformation rules.
# - Ensure data type consistency.
# - Maintain cross-layer traceability.
# - Ensure processing idempotency.
# 
# ---


# CELL ********************

# ============================================================
# 01 — Configuração dos parâmetros de transformação
# 01 — Transformation parameters configuration
# ============================================================

# Importar funções do PySpark
# Import PySpark functions
from pyspark.sql import functions as F

# Importar os tipos de dados necessários
# Import required data types
from pyspark.sql.types import (
    StringType,
    IntegerType,
    DecimalType,
    TimestampType
)

# Importar bibliotecas padrão do Python
# Import Python standard libraries
from datetime import datetime, timezone
from uuid import uuid4

# Identificar o conjunto de dados
# Identify the dataset
dataset_name = "telco_customer_churn"

# Configurar as tabelas de origem e destino
# Configure source and target tables
bronze_table = "bronze.customers"
silver_table = "silver.customers"
audit_table = "audit.transformation_log"

# Configurar os parâmetros de validação
# Configure validation parameters
expected_rows = 7043
expected_business_columns = 21
expected_technical_columns = 5

expected_source_columns = (
    expected_business_columns
    + expected_technical_columns
)

# Definir a chave de negócio na origem
# Define the source business key
source_business_key = "customerID"

# Definir a chave de negócio no destino
# Define the target business key
target_business_key = "customer_id"

# Definir a estratégia de processamento
# Define the processing strategy
load_type = "FULL"

# Exibir os parâmetros configurados
# Display configured parameters
print("=" * 60)
print("Parâmetros de transformação / Transformation parameters")
print("=" * 60)

print(f"Dataset: {dataset_name}")
print(f"Origem / Source: {bronze_table}")
print(f"Destino / Target: {silver_table}")
print(f"Auditoria / Audit: {audit_table}")
print(f"Tipo de carga / Load type: {load_type}")

print("-" * 60)

print(f"Registros esperados / Expected rows: {expected_rows}")
print(f"Colunas esperadas / Expected columns: {expected_source_columns}")
print(f"Chave de origem / Source key: {source_business_key}")
print(f"Chave de destino / Target key: {target_business_key}")

print("=" * 60)
print("Status: SUCCESS")
print("=" * 60)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 02 — Leitura e validação da tabela Bronze
# 02 — Bronze table reading and validation
# ============================================================

# Verificar a existência da tabela de origem
# Check whether the source table exists
if not spark.catalog.tableExists(bronze_table):
    raise ValueError(
        f"Tabela não encontrada / Table not found: {bronze_table}"
    )

# Carregar os dados da camada Bronze
# Load Bronze layer data
df_bronze = spark.table(bronze_table)

# Obter as dimensões do DataFrame
# Retrieve DataFrame dimensions
source_rows = df_bronze.count()
source_columns = len(df_bronze.columns)

# Verificar a presença da chave de negócio
# Check business key availability
business_key_exists = (
    source_business_key in df_bronze.columns
)

# Exibir os resultados da leitura
# Display reading results
print("=" * 60)
print("Validação da origem / Source validation")
print("=" * 60)

print(f"Tabela / Table: {bronze_table}")
print(f"Registros esperados / Expected rows: {expected_rows}")
print(f"Registros encontrados / Actual rows: {source_rows}")

print("-" * 60)

print(f"Colunas esperadas / Expected columns: {expected_source_columns}")
print(f"Colunas encontradas / Actual columns: {source_columns}")
print(f"Chave de negócio / Business key: {source_business_key}")
print(f"Chave encontrada / Key found: {business_key_exists}")

# Validar a quantidade de registros
# Validate row count
if source_rows != expected_rows:
    raise ValueError(
        f"Quantidade inesperada de registros / "
        f"Unexpected row count: {source_rows}"
    )

# Validar a quantidade de colunas
# Validate column count
if source_columns != expected_source_columns:
    raise ValueError(
        f"Quantidade inesperada de colunas / "
        f"Unexpected column count: {source_columns}"
    )

# Validar a existência da chave de negócio
# Validate business key existence
if not business_key_exists:
    raise ValueError(
        "Chave de negócio ausente / Missing business key"
    )

# Confirmar a validação
# Confirm validation
print("=" * 60)
print("Status: SUCCESS")
print("=" * 60)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 03 — Investigação de valores ausentes em TotalCharges
# 03 — Investigation of missing TotalCharges values
# ============================================================

# Definir a condição de valores ausentes
# Define the missing value condition
missing_total_charges_condition = (
    F.col("TotalCharges").isNull()
    | F.col("TotalCharges").rlike(r"^\s*$")
)

# Selecionar os registros com valores ausentes
# Select records with missing values
df_missing_total_charges = (
    df_bronze
    .filter(missing_total_charges_condition)
)

# Contar os registros identificados
# Count identified records
missing_total_charges_count = (
    df_missing_total_charges.count()
)

# Calcular o percentual de valores ausentes
# Calculate the percentage of missing values
missing_total_charges_pct = round(
    (missing_total_charges_count / source_rows) * 100,
    4
)

# Exibir os indicadores da investigação
# Display investigation metrics
print("=" * 60)
print("Investigação de valores ausentes / Missing values investigation")
print("=" * 60)

print(f"Total de registros / Total rows: {source_rows}")

print(
    f"TotalCharges ausentes / Missing TotalCharges: "
    f"{missing_total_charges_count}"
)

print(
    f"Percentual / Percentage: "
    f"{missing_total_charges_pct}%"
)

print("=" * 60)

# Exibir os registros para análise de negócio
# Display records for business analysis
display(
    df_missing_total_charges
    .select(
        "customerID",
        "tenure",
        "Contract",
        "MonthlyCharges",
        "TotalCharges",
        "Churn"
    )
    .orderBy("customerID")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 04 — Validação da hipótese de negócio
# 04 — Business hypothesis validation
# ============================================================

# Converter temporariamente o tempo de relacionamento
# Temporarily convert customer tenure
tenure_numeric = F.expr("try_cast(trim(tenure) AS INT)")

# Identificar clientes com zero meses
# Identify customers with zero months of tenure
zero_tenure_condition = tenure_numeric == 0

# Identificar clientes com mais de zero meses
# Identify customers with more than zero months of tenure
positive_tenure_condition = tenure_numeric > 0

# Consolidar os indicadores da hipótese
# Consolidate business hypothesis metrics
hypothesis_metrics = df_bronze.agg(

    F.count(
        F.when(zero_tenure_condition, 1)
    ).alias("zero_tenure"),

    F.count(
        F.when(
            zero_tenure_condition
            & missing_total_charges_condition,
            1
        )
    ).alias("zero_tenure_missing"),

    F.count(
        F.when(
            zero_tenure_condition
            & ~missing_total_charges_condition,
            1
        )
    ).alias("zero_tenure_filled"),

    F.count(
        F.when(
            positive_tenure_condition
            & missing_total_charges_condition,
            1
        )
    ).alias("positive_tenure_missing"),

    F.count(
        F.when(
            tenure_numeric.isNull()
            | (tenure_numeric < 0),
            1
        )
    ).alias("invalid_tenure")

).first().asDict()

# Recuperar os resultados
# Retrieve results
zero_tenure = hypothesis_metrics["zero_tenure"]

zero_tenure_missing = (
    hypothesis_metrics["zero_tenure_missing"]
)

zero_tenure_filled = (
    hypothesis_metrics["zero_tenure_filled"]
)

positive_tenure_missing = (
    hypothesis_metrics["positive_tenure_missing"]
)

invalid_tenure = hypothesis_metrics["invalid_tenure"]

# Exibir os resultados da investigação
# Display investigation results
print("=" * 60)
print("Hipótese de negócio / Business hypothesis")
print("=" * 60)

print(f"Tenure = 0: {zero_tenure}")

print(
    f"Tenure = 0 e TotalCharges ausente / Missing: "
    f"{zero_tenure_missing}"
)

print(
    f"Tenure = 0 e TotalCharges preenchido / Filled: "
    f"{zero_tenure_filled}"
)

print(
    f"Tenure > 0 e TotalCharges ausente / Missing: "
    f"{positive_tenure_missing}"
)

print(
    f"Tenure inválido / Invalid tenure: "
    f"{invalid_tenure}"
)

# Validar a consistência do padrão observado
# Validate the consistency of the observed pattern
hypothesis_validated = (
    zero_tenure_missing == missing_total_charges_count
    and missing_total_charges_count > 0
    and zero_tenure_filled == 0
    and positive_tenure_missing == 0
    and invalid_tenure == 0
)

print("=" * 60)

if hypothesis_validated:
    print("Status: SUCCESS")
else:
    print("Status: REVIEW_REQUIRED")

print("=" * 60)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ---
# 
# ## PT-BR | Regra de negócio — Tratamento de TotalCharges
# 
# ### Contexto
# 
# Durante a análise de qualidade dos dados da camada Bronze,
# foram identificados 11 registros com valores em branco na
# coluna `TotalCharges`, representando aproximadamente 0,1562%
# dos 7.043 registros do dataset.
# 
# ### Investigação
# 
# Foi realizada uma análise cruzada entre as variáveis
# `tenure` e `TotalCharges`.
# 
# | Indicador | Resultado |
# |---|---:|
# | Clientes com tenure igual a zero | 11 |
# | Clientes com tenure zero e TotalCharges ausente | 11 |
# | Clientes com tenure zero e TotalCharges preenchido | 0 |
# | Clientes com tenure positivo e TotalCharges ausente | 0 |
# | Valores inválidos de tenure | 0 |
# 
# ### Hipótese de negócio
# 
# O padrão observado é compatível com clientes recém-ativados
# que ainda não completaram o primeiro ciclo de faturamento.
# 
# Embora o dataset não disponibilize informações detalhadas
# sobre os ciclos de faturamento, os resultados sustentam
# a adoção dessa hipótese para fins de tratamento analítico.
# 
# ### Regra de tratamento — BR-001
# 
# - Substituir valores ausentes de `TotalCharges` por 0,00
#   exclusivamente quando `tenure` for igual a zero.
# - Preservar os valores originalmente preenchidos.
# - Sinalizar valores ausentes associados a tenure positivo.
# - Manter todos os registros de clientes válidos.
# - Registrar as imputações na coluna `_total_charges_imputed`.
# - Preservar os dados originais na camada Bronze.
# 
# ### Justificativa
# 
# A imputação condicional utiliza o contexto de negócio
# e as evidências observadas no dataset, preservando a
# população de clientes e permitindo a rastreabilidade
# das transformações realizadas.
# 
# ### Resultado esperado
# 
# - 7.043 registros preservados.
# - 11 valores imputados.
# - Nenhum valor ausente em TotalCharges.
# - Rastreabilidade das imputações realizadas.
# 
# ---
# 
# ## EN | Business Rule — TotalCharges Treatment
# 
# ### Context
# 
# During the Bronze layer data quality assessment,
# 11 records containing blank values in the `TotalCharges`
# column were identified, representing approximately
# 0.1562% of the 7,043 dataset records.
# 
# ### Investigation
# 
# A cross-variable analysis was performed between
# `tenure` and `TotalCharges`.
# 
# | Metric | Result |
# |---|---:|
# | Customers with zero tenure | 11 |
# | Customers with zero tenure and missing TotalCharges | 11 |
# | Customers with zero tenure and populated TotalCharges | 0 |
# | Customers with positive tenure and missing TotalCharges | 0 |
# | Invalid tenure values | 0 |
# 
# ### Business Hypothesis
# 
# The observed pattern is consistent with recently activated
# customers who may not yet have completed their first
# billing cycle.
# 
# Although the dataset does not provide detailed billing
# cycle information, the results support adopting this
# hypothesis for analytical data treatment.
# 
# ### Treatment Rule — BR-001
# 
# - Replace missing `TotalCharges` values with 0.00
#   exclusively when `tenure` equals zero.
# - Preserve originally populated values.
# - Flag missing values associated with positive tenure.
# - Retain all valid customer records.
# - Track imputations using the `_total_charges_imputed` column.
# - Preserve original data in the Bronze layer.
# 
# ### Rationale
# 
# Conditional imputation incorporates business context
# and the evidence observed in the dataset, preserving
# the customer population and enabling transformation
# traceability.
# 
# ### Expected Results
# 
# - 7,043 records preserved.
# - 11 imputed values.
# - No missing TotalCharges values.
# - Traceability of all imputations.
# 
# ---


# CELL ********************

# ============================================================
# 05 — Padronização dos nomes das colunas
# 05 — Column name standardization
# ============================================================

# Definir o mapeamento das colunas de negócio
# Define the business column mapping
column_mapping = {
    "customerID": "customer_id",
    "gender": "gender",
    "SeniorCitizen": "senior_citizen",
    "Partner": "partner",
    "Dependents": "dependents",
    "tenure": "tenure",
    "PhoneService": "phone_service",
    "MultipleLines": "multiple_lines",
    "InternetService": "internet_service",
    "OnlineSecurity": "online_security",
    "OnlineBackup": "online_backup",
    "DeviceProtection": "device_protection",
    "TechSupport": "tech_support",
    "StreamingTV": "streaming_tv",
    "StreamingMovies": "streaming_movies",
    "Contract": "contract",
    "PaperlessBilling": "paperless_billing",
    "PaymentMethod": "payment_method",
    "MonthlyCharges": "monthly_charges",
    "TotalCharges": "total_charges",
    "Churn": "churn"
}

# Identificar as colunas técnicas de origem
# Identify source technical columns
technical_columns = [
    "_ingestion_id",
    "_ingestion_timestamp",
    "_source_file",
    "_source_path",
    "_load_type"
]

# Validar a existência das colunas esperadas
# Validate the existence of expected columns
expected_columns = (
    set(column_mapping.keys()) | set(technical_columns)
)

missing_columns = expected_columns - set(df_bronze.columns)

unexpected_columns = set(df_bronze.columns) - expected_columns

if missing_columns or unexpected_columns:
    raise ValueError(
        f"Colunas ausentes / Missing columns: {sorted(missing_columns)} | "
        f"Colunas adicionais / Unexpected columns: {sorted(unexpected_columns)}"
    )

# Verificar nomes duplicados no mapeamento
# Check for duplicate names in the mapping
target_columns = (
    list(column_mapping.values()) + technical_columns
)

if len(target_columns) != len(set(target_columns)):
    raise ValueError(
        "Nomes duplicados / Duplicate column names"
    )

# Padronizar os nomes das colunas de negócio
# Standardize business column names
df_standardized = df_bronze.select(
    *[
        F.col(original_name).alias(new_name)
        for original_name, new_name in column_mapping.items()
    ],
    *[
        F.col(column_name)
        for column_name in technical_columns
    ]
)

# Validar a estrutura após a padronização
# Validate the structure after standardization
if df_standardized.columns != target_columns:
    raise ValueError(
        "Falha na padronização / Standardization failed"
    )

# Exibir o mapeamento das colunas
# Display the column mapping
print("=" * 65)
print("Padronização de colunas / Column standardization")
print("=" * 65)

print(f"{'Original':<30} {'Padronizado / Standardized'}")
print("-" * 65)

for original_name, new_name in column_mapping.items():
    print(f"{original_name:<30} {new_name}")

print("=" * 65)

# Exibir indicadores de controle
# Display control metrics
print(f"Colunas de negócio / Business columns: {len(column_mapping)}")
print(f"Colunas técnicas / Technical columns: {len(technical_columns)}")
print(f"Total de colunas / Total columns: {len(df_standardized.columns)}")

print("=" * 65)
print("Status: SUCCESS")
print("=" * 65)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 06 — Limpeza e normalização dos campos textuais
# 06 — Text field cleansing and normalization
# ============================================================

# Identificar as colunas de negócio
# Identify business columns
business_columns = list(column_mapping.values())

# Definir a função de limpeza textual
# Define the text cleansing function
def clean_text_column(column_name):

    # Remover espaços nas extremidades
    # Remove leading and trailing whitespace
    cleaned_value = F.regexp_replace(
        F.col(column_name),
        r"^\s+|\s+$",
        ""
    )

    # Converter textos vazios em valores nulos
    # Convert empty strings to null values
    return (
        F.when(
            cleaned_value == "",
            F.lit(None).cast(StringType())
        )
        .otherwise(cleaned_value)
        .alias(column_name)
    )

# Aplicar a limpeza nas colunas de negócio
# Apply cleansing to business columns
df_cleaned = df_standardized.select(
    *[
        clean_text_column(column_name)
        for column_name in business_columns
    ],
    *[
        F.col(column_name)
        for column_name in technical_columns
    ]
)

# Calcular os valores nulos após a limpeza
# Calculate null values after cleansing
null_metrics = df_cleaned.agg(
    *[
        F.count(
            F.when(F.col(column_name).isNull(), 1)
        ).alias(column_name)
        for column_name in business_columns
    ]
).first().asDict()

# Identificar as colunas com valores nulos
# Identify columns containing null values
columns_with_nulls = {
    column_name: null_count
    for column_name, null_count in null_metrics.items()
    if null_count > 0
}

# Validar a preservação da quantidade de registros
# Validate row count preservation
cleaned_rows = df_cleaned.count()

if cleaned_rows != source_rows:
    raise ValueError(
        "Divergência de registros / Row count mismatch"
    )

# Validar a preservação da estrutura
# Validate structure preservation
if df_cleaned.columns != df_standardized.columns:
    raise ValueError(
        "Estrutura alterada / Structure mismatch"
    )

# Exibir os resultados da limpeza
# Display cleansing results
print("=" * 60)
print("Limpeza textual / Text cleansing")
print("=" * 60)

print(f"Registros de origem / Source rows: {source_rows}")
print(f"Registros após limpeza / Cleaned rows: {cleaned_rows}")
print(f"Colunas de negócio / Business columns: {len(business_columns)}")
print(f"Colunas técnicas / Technical columns: {len(technical_columns)}")

print("-" * 60)
print("Colunas com valores nulos / Columns with null values")

for column_name, null_count in columns_with_nulls.items():
    print(f"{column_name}: {null_count}")

print("-" * 60)

print(
    f"Total de valores nulos / Total null values: "
    f"{sum(null_metrics.values())}"
)

print("=" * 60)
print("Status: SUCCESS")
print("=" * 60)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 07. Conversão dos tipos de dados
# 07. Data type conversion
# ============================================================

# Definir os tipos de dados esperados
# Define expected data types

numeric_type_mapping = {
    "senior_citizen": "INT",
    "tenure": "INT",
    "monthly_charges": "DECIMAL(12,2)",
    "total_charges": "DECIMAL(12,2)"
}

# Definir padrões válidos para os valores numéricos
# Define valid patterns for numeric values

numeric_patterns = {
    "senior_citizen": r"^[+-]?\d+$",
    "tenure": r"^[+-]?\d+$",
    "monthly_charges": r"^[+-]?\d+(?:\.\d{1,2})?$",
    "total_charges": r"^[+-]?\d+(?:\.\d{1,2})?$"
}

# ------------------------------------------------------------
# Validar possíveis erros de conversão
# Validate potential conversion errors
# ------------------------------------------------------------

conversion_metrics = df_cleaned.agg(
    *[
        F.sum(
            F.when(
                F.col(column_name).isNotNull()
                & (
                    ~F.col(column_name).rlike(
                        numeric_patterns[column_name]
                    )
                    | F.expr(
                        f"try_cast({column_name} AS {data_type})"
                    ).isNull()
                ),
                1
            ).otherwise(0)
        ).alias(column_name)

        for column_name, data_type
        in numeric_type_mapping.items()
    ]
).first().asDict()

# Calcular o total de erros de conversão
# Calculate total conversion errors

total_conversion_errors = sum(
    conversion_metrics.values()
)

# Exibir os resultados da validação
# Display validation results

print("=" * 60)
print("Conversão de tipos / Data type conversion")
print("=" * 60)

for column_name, error_count in conversion_metrics.items():

    print(
        f"{column_name:<25} "
        f"Erros / Errors: {error_count}"
    )

print("-" * 60)

print(
    f"Total de erros / Total errors: "
    f"{total_conversion_errors}"
)

# Interromper a execução em caso de conversão inválida
# Stop execution if invalid conversions are detected

if total_conversion_errors > 0:

    raise ValueError(
        "Conversões inválidas identificadas / "
        "Invalid conversions detected"
    )

# ------------------------------------------------------------
# Aplicar os tipos de dados
# Apply data types
# ------------------------------------------------------------

df_typed = df_cleaned.select(
    *[
        F.expr(
            f"try_cast({column_name} AS "
            f"{numeric_type_mapping[column_name]})"
        ).alias(column_name)

        if column_name in numeric_type_mapping

        else F.col(column_name)

        for column_name in df_cleaned.columns
    ]
)

# ------------------------------------------------------------
# Validar os resultados da conversão
# Validate conversion results
# ------------------------------------------------------------

typed_metrics = df_typed.agg(
    F.count("*").alias("total_rows"),

    F.sum(
        F.when(
            F.col("total_charges").isNull(),
            1
        ).otherwise(0)
    ).alias("missing_total_charges")

).first()

typed_rows = typed_metrics["total_rows"]

typed_columns = len(df_typed.columns)

typed_missing_total_charges = (
    typed_metrics["missing_total_charges"]
)

# Validar a preservação dos registros
# Validate record preservation

if typed_rows != cleaned_rows:

    raise ValueError(
        "Divergência de registros / Row count mismatch"
    )

# Validar a preservação das colunas
# Validate column preservation

if df_typed.columns != df_cleaned.columns:

    raise ValueError(
        "Divergência de colunas / Column mismatch"
    )

# Validar a preservação dos valores ausentes
# Validate missing value preservation

if typed_missing_total_charges != missing_total_charges_count:

    raise ValueError(
        "Divergência de valores ausentes / "
        "Missing value mismatch"
    )

# ------------------------------------------------------------
# Exibir os tipos de dados convertidos
# Display converted data types
# ------------------------------------------------------------

print("=" * 60)
print("Tipos convertidos / Converted data types")
print("=" * 60)

for column_name in numeric_type_mapping:

    current_type = (
        df_typed.schema[column_name]
        .dataType.simpleString()
    )

    print(
        f"{column_name:<25} {current_type}"
    )

print("-" * 60)

print(f"Registros / Rows: {typed_rows}")

print(f"Colunas / Columns: {typed_columns}")

print(
    f"TotalCharges ausentes / Missing TotalCharges: "
    f"{typed_missing_total_charges}"
)

print("=" * 60)
print("Status: SUCCESS")
print("=" * 60)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 08. Aplicação da regra de negócio BR-001
# 08. Business rule application BR-001
# ============================================================

# Definir a condição de imputação
# Define the imputation condition

imputation_condition = (
    (F.col("tenure") == 0)
    & F.col("total_charges").isNull()
)

# Identificar valores ausentes fora da regra de negócio
# Identify missing values outside the business rule

unexpected_missing_condition = (
    F.col("total_charges").isNull()
    & (
        F.col("tenure").isNull()
        | (F.col("tenure") != 0)
    )
)

unexpected_missing_count = (
    df_typed
    .filter(unexpected_missing_condition)
    .count()
)

# Interromper caso existam situações não previstas
# Stop if unexpected situations are detected

if unexpected_missing_count > 0:

    raise ValueError(
        "Valores ausentes fora da regra BR-001 / "
        "Missing values outside rule BR-001"
    )

# ------------------------------------------------------------
# Aplicar a regra de imputação
# Apply the imputation rule
# ------------------------------------------------------------

df_imputed = (
    df_typed

    # Criar indicador de imputação
    # Create imputation flag

    .withColumn(
        "_total_charges_imputed",
        F.coalesce(
            imputation_condition,
            F.lit(False)
        )
    )

    # Substituir valores ausentes elegíveis por zero
    # Replace eligible missing values with zero

    .withColumn(
        "total_charges",
        F.when(
            F.col("_total_charges_imputed"),
            F.lit(0).cast(DecimalType(12, 2))
        ).otherwise(
            F.col("total_charges")
        )
    )
)

# ------------------------------------------------------------
# Calcular métricas de validação
# Calculate validation metrics
# ------------------------------------------------------------

imputation_metrics = df_imputed.agg(

    F.count("*").alias("total_rows"),

    F.sum(
        F.when(
            F.col("_total_charges_imputed"),
            1
        ).otherwise(0)
    ).alias("imputed_values"),

    F.sum(
        F.when(
            F.col("total_charges").isNull(),
            1
        ).otherwise(0)
    ).alias("remaining_nulls"),

    F.sum(
        F.when(
            F.col("_total_charges_imputed")
            & (
                ~F.col("tenure").eqNullSafe(0)
                | ~F.col("total_charges").eqNullSafe(0)
            ),
            1
        ).otherwise(0)
    ).alias("invalid_imputations")

).first()

# Armazenar métricas para auditoria
# Store metrics for auditing

imputed_rows = imputation_metrics["total_rows"]

imputed_values = imputation_metrics["imputed_values"]

remaining_nulls = imputation_metrics["remaining_nulls"]

invalid_imputations = (
    imputation_metrics["invalid_imputations"]
)

imputed_columns = len(df_imputed.columns)

# Calcular percentual de imputação
# Calculate imputation percentage

imputation_percentage = round(
    (imputed_values / imputed_rows) * 100,
    4
)

# ------------------------------------------------------------
# Validar a aplicação da regra de negócio
# Validate business rule application
# ------------------------------------------------------------

# Validar a quantidade de registros
# Validate record count

if imputed_rows != typed_rows:

    raise ValueError(
        "Divergência de registros / Row count mismatch"
    )

# Validar a quantidade de colunas
# Validate column count

if imputed_columns != typed_columns + 1:

    raise ValueError(
        "Quantidade inválida de colunas / "
        "Invalid column count"
    )

# Validar a quantidade de imputações
# Validate imputation count

if imputed_values != typed_missing_total_charges:

    raise ValueError(
        "Quantidade inesperada de imputações / "
        "Unexpected imputation count"
    )

# Validar valores nulos remanescentes
# Validate remaining null values

if remaining_nulls > 0:

    raise ValueError(
        "Valores nulos remanescentes / "
        "Remaining null values"
    )

# Validar a consistência das imputações
# Validate imputation consistency

if invalid_imputations > 0:

    raise ValueError(
        "Imputações inválidas / Invalid imputations"
    )

# Validar a precisão monetária
# Validate monetary precision

if (
    df_imputed.schema["total_charges"].dataType
    != DecimalType(12, 2)
):

    raise ValueError(
        "Tipo monetário incorreto / "
        "Invalid monetary data type"
    )

# ------------------------------------------------------------
# Exibir os resultados do tratamento
# Display treatment results
# ------------------------------------------------------------

print("=" * 65)
print("Regra de negócio BR-001 / Business rule BR-001")
print("=" * 65)

print(f"Registros antes / Rows before: {typed_rows}")
print(f"Registros depois / Rows after: {imputed_rows}")

print("-" * 65)

print(
    f"Nulos antes / Nulls before: "
    f"{typed_missing_total_charges}"
)

print(
    f"Valores imputados / Imputed values: "
    f"{imputed_values}"
)

print(
    f"Percentual / Percentage: "
    f"{imputation_percentage}%"
)

print(
    f"Nulos depois / Nulls after: "
    f"{remaining_nulls}"
)

print(
    f"Imputações inválidas / Invalid imputations: "
    f"{invalid_imputations}"
)

print("-" * 65)

print(f"Colunas antes / Columns before: {typed_columns}")
print(f"Colunas depois / Columns after: {imputed_columns}")

print(
    "Tipo monetário / Monetary type: "
    f"{df_imputed.schema['total_charges'].dataType.simpleString()}"
)

print("=" * 65)
print("Status: SUCCESS")
print("=" * 65)

# Exibir os registros tratados
# Display treated records

display(
    df_imputed
    .filter(F.col("_total_charges_imputed"))
    .select(
        "customer_id",
        "tenure",
        "contract",
        "monthly_charges",
        "total_charges",
        "_total_charges_imputed",
        "churn"
    )
    .orderBy("customer_id")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 09. Validação da chave de negócio BR-002
# 09. Business key validation BR-002
# ============================================================

# Definir o padrão esperado para o identificador
# Define the expected customer identifier pattern

customer_id_pattern = r"^[0-9]{4}-[A-Z]{5}$"

# Definir a coluna utilizada como chave de negócio
# Define the business key column

customer_key = F.col(target_business_key)

# ------------------------------------------------------------
# Definir condições de validação
# Define validation conditions
# ------------------------------------------------------------

# Identificadores nulos
# Null identifiers

null_id_condition = customer_key.isNull()

# Identificadores vazios ou em branco
# Empty or blank identifiers

blank_id_condition = (
    customer_key.isNotNull()
    & customer_key.rlike(r"^\s*$")
)

# Identificadores com formato inválido
# Identifiers with invalid format

invalid_format_condition = (
    customer_key.isNotNull()
    & ~customer_key.rlike(r"^\s*$")
    & ~customer_key.rlike(customer_id_pattern)
)

# ------------------------------------------------------------
# Calcular métricas de qualidade
# Calculate data quality metrics
# ------------------------------------------------------------

customer_key_metrics = df_imputed.agg(

    F.count("*").alias("total_rows"),

    F.countDistinct(
        customer_key
    ).alias("distinct_customers"),

    F.sum(
        F.when(
            null_id_condition, 1
        ).otherwise(0)
    ).alias("null_ids"),

    F.sum(
        F.when(
            blank_id_condition, 1
        ).otherwise(0)
    ).alias("blank_ids"),

    F.sum(
        F.when(
            invalid_format_condition, 1
        ).otherwise(0)
    ).alias("invalid_format_ids")

).first()

# Armazenar métricas para auditoria
# Store metrics for auditing

customer_rows = customer_key_metrics["total_rows"]

distinct_customers = (
    customer_key_metrics["distinct_customers"]
)

null_customer_ids = customer_key_metrics["null_ids"]

blank_customer_ids = customer_key_metrics["blank_ids"]

invalid_format_ids = (
    customer_key_metrics["invalid_format_ids"]
)

invalid_customer_ids = (
    null_customer_ids
    + blank_customer_ids
    + invalid_format_ids
)

# ------------------------------------------------------------
# Identificar clientes duplicados
# Identify duplicate customers
# ------------------------------------------------------------

df_duplicate_customers = (
    df_imputed
    .filter(
        customer_key.isNotNull()
        & ~blank_id_condition
    )
    .groupBy(target_business_key)
    .count()
    .filter(F.col("count") > 1)
)

duplicate_metrics = df_duplicate_customers.agg(

    F.count("*").alias("duplicate_ids"),

    F.coalesce(
        F.sum(F.col("count") - 1),
        F.lit(0)
    ).alias("duplicate_records")

).first()

duplicate_customer_ids = (
    duplicate_metrics["duplicate_ids"]
)

duplicate_records = (
    duplicate_metrics["duplicate_records"]
)

# ------------------------------------------------------------
# Exibir resultados da validação
# Display validation results
# ------------------------------------------------------------

print("=" * 65)
print("Chave de negócio BR-002 / Business key BR-002")
print("=" * 65)

print(
    f"Chave de negócio / Business key: "
    f"{target_business_key}"
)

print(f"Registros / Rows: {customer_rows}")

print(
    f"Clientes distintos / Distinct customers: "
    f"{distinct_customers}"
)

print("-" * 65)

print(f"IDs nulos / Null IDs: {null_customer_ids}")

print(f"IDs vazios / Blank IDs: {blank_customer_ids}")

print(
    f"Formato inválido / Invalid format: "
    f"{invalid_format_ids}"
)

print(
    f"Total de IDs inválidos / Total invalid IDs: "
    f"{invalid_customer_ids}"
)

print(
    f"IDs duplicados / Duplicate IDs: "
    f"{duplicate_customer_ids}"
)

print(
    f"Registros excedentes / Excess records: "
    f"{duplicate_records}"
)

# ------------------------------------------------------------
# Exibir inconsistências, caso existam
# Display inconsistencies, if any
# ------------------------------------------------------------

if invalid_customer_ids > 0:

    display(
        df_imputed
        .filter(
            null_id_condition
            | blank_id_condition
            | invalid_format_condition
        )
        .select(target_business_key)
        .limit(20)
    )

if duplicate_customer_ids > 0:

    display(df_duplicate_customers.limit(20))

# ------------------------------------------------------------
# Validar a integridade da chave de negócio
# Validate business key integrity
# ------------------------------------------------------------

if invalid_customer_ids > 0:

    raise ValueError(
        "Identificadores inválidos / Invalid customer IDs"
    )

if duplicate_customer_ids > 0:

    raise ValueError(
        "Identificadores duplicados / Duplicate customer IDs"
    )

if customer_rows != source_rows:

    raise ValueError(
        "Divergência de registros / Row count mismatch"
    )

if distinct_customers != source_rows:

    raise ValueError(
        "Divergência de clientes / Customer count mismatch"
    )

# Registrar o resultado da validação
# Record validation result

business_key_validated = True

print("=" * 65)
print("Status: SUCCESS")
print("=" * 65)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 10. Validação dos valores monetários BR-003
# 10. Monetary values validation BR-003
# ============================================================

# Definir as colunas monetárias
# Define monetary columns

monthly = F.col("monthly_charges")
total = F.col("total_charges")
tenure = F.col("tenure")

# Inicializar o resultado da validação
# Initialize validation result

monetary_values_validated = False

# ------------------------------------------------------------
# Validar os tipos monetários
# Validate monetary data types
# ------------------------------------------------------------

expected_monetary_type = DecimalType(12, 2)

monetary_types_valid = (
    df_imputed.schema["monthly_charges"].dataType
    == expected_monetary_type
    and
    df_imputed.schema["total_charges"].dataType
    == expected_monetary_type
)

if not monetary_types_valid:

    raise TypeError(
        "Tipos monetários inválidos / "
        "Invalid monetary data types"
    )

# ------------------------------------------------------------
# Definir condições de inconsistência
# Define inconsistency conditions
# ------------------------------------------------------------

null_monthly_condition = monthly.isNull()

invalid_monthly_condition = monthly <= 0

null_total_condition = total.isNull()

negative_total_condition = total < 0

zero_total_positive_tenure_condition = (
    (tenure > 0)
    & (total == 0)
)

# ------------------------------------------------------------
# Calcular métricas de qualidade e estatísticas
# Calculate quality metrics and statistics
# ------------------------------------------------------------

monetary_metrics = df_imputed.agg(

    F.count("*").alias("total_rows"),

    F.sum(
        F.when(null_monthly_condition, 1)
        .otherwise(0)
    ).alias("null_monthly"),

    F.sum(
        F.when(invalid_monthly_condition, 1)
        .otherwise(0)
    ).alias("invalid_monthly"),

    F.sum(
        F.when(null_total_condition, 1)
        .otherwise(0)
    ).alias("null_total"),

    F.sum(
        F.when(negative_total_condition, 1)
        .otherwise(0)
    ).alias("negative_total"),

    F.sum(
        F.when(
            zero_total_positive_tenure_condition,
            1
        ).otherwise(0)
    ).alias("zero_total_positive_tenure"),

    F.sum(
        F.when(total == 0, 1)
        .otherwise(0)
    ).alias("zero_total"),

    # Estatísticas das cobranças mensais
    # Monthly charges statistics

    F.min(monthly).alias("min_monthly"),

    F.max(monthly).alias("max_monthly"),

    F.round(
        F.avg(monthly), 2
    ).alias("avg_monthly"),

    # Estatísticas das cobranças acumuladas
    # Total charges statistics

    F.min(total).alias("min_total"),

    F.max(total).alias("max_total"),

    F.round(
        F.avg(total), 2
    ).alias("avg_total")

).first().asDict()

# ------------------------------------------------------------
# Armazenar métricas para auditoria
# Store metrics for auditing
# ------------------------------------------------------------

null_monthly_charges = monetary_metrics["null_monthly"]

invalid_monthly_charges = monetary_metrics["invalid_monthly"]

null_total_charges = monetary_metrics["null_total"]

negative_total_charges = monetary_metrics["negative_total"]

zero_total_positive_tenure = (
    monetary_metrics["zero_total_positive_tenure"]
)

zero_total_charges = monetary_metrics["zero_total"]

# Calcular o total de violações críticas
# Calculate total critical violations

monetary_violations = (
    null_monthly_charges
    + invalid_monthly_charges
    + null_total_charges
    + negative_total_charges
)

# ------------------------------------------------------------
# Exibir os resultados da validação
# Display validation results
# ------------------------------------------------------------

print("=" * 65)
print("Valores monetários BR-003 / Monetary values BR-003")
print("=" * 65)

print(
    f"Registros / Rows: "
    f"{monetary_metrics['total_rows']}"
)

print(
    f"Tipos corretos / Correct types: "
    f"{monetary_types_valid}"
)

print("-" * 65)

print("Cobranças mensais / Monthly charges")
print("-" * 65)

print(f"Nulos / Nulls: {null_monthly_charges}")

print(
    f"Valores não positivos / Non-positive values: "
    f"{invalid_monthly_charges}"
)

print(f"Mínimo / Minimum: {monetary_metrics['min_monthly']}")
print(f"Máximo / Maximum: {monetary_metrics['max_monthly']}")
print(f"Média / Average: {monetary_metrics['avg_monthly']}")

print("-" * 65)

print("Cobranças acumuladas / Total charges")
print("-" * 65)

print(f"Nulos / Nulls: {null_total_charges}")

print(
    f"Valores negativos / Negative values: "
    f"{negative_total_charges}"
)

print(
    f"Valores iguais a zero / Zero values: "
    f"{zero_total_charges}"
)

print(
    f"Zero com tenure positivo / Zero with positive tenure: "
    f"{zero_total_positive_tenure}"
)

print(f"Mínimo / Minimum: {monetary_metrics['min_total']}")
print(f"Máximo / Maximum: {monetary_metrics['max_total']}")
print(f"Média / Average: {monetary_metrics['avg_total']}")

print("-" * 65)

print(
    f"Violações críticas / Critical violations: "
    f"{monetary_violations}"
)

# ------------------------------------------------------------
# Exibir possíveis inconsistências
# Display potential inconsistencies
# ------------------------------------------------------------

if monetary_violations > 0 or zero_total_positive_tenure > 0:

    display(
        df_imputed
        .filter(
            null_monthly_condition
            | invalid_monthly_condition
            | null_total_condition
            | negative_total_condition
            | zero_total_positive_tenure_condition
        )
        .select(
            "customer_id",
            "tenure",
            "monthly_charges",
            "total_charges",
            "_total_charges_imputed"
        )
        .limit(20)
    )

# ------------------------------------------------------------
# Validar as regras monetárias
# Validate monetary rules
# ------------------------------------------------------------

if monetary_violations > 0:

    raise ValueError(
        "Violações monetárias identificadas / "
        "Monetary violations detected"
    )

if zero_total_positive_tenure > 0:

    raise ValueError(
        "Cobrança acumulada zero exige investigação / "
        "Zero total charges require investigation"
    )

# Registrar o resultado da validação
# Record validation result

monetary_values_validated = True

print("=" * 65)
print("Status: SUCCESS")
print("=" * 65)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 11. Validação do tempo de permanência BR-004
# 11. Customer tenure validation BR-004
# ============================================================

# Inicializar o resultado da validação
# Initialize validation result

tenure_validated = False

# Definir as colunas utilizadas na análise
# Define columns used in the analysis

tenure_col = F.col("tenure")

imputed_flag = F.col("_total_charges_imputed")

total_charges_col = F.col("total_charges")

# ------------------------------------------------------------
# Validar o tipo de dado
# Validate data type
# ------------------------------------------------------------

tenure_type_valid = (
    df_imputed.schema["tenure"].dataType
    == IntegerType()
)

if not tenure_type_valid:

    raise TypeError(
        "Tipo de tenure inválido / Invalid tenure data type"
    )

# ------------------------------------------------------------
# Definir condições de validação
# Define validation conditions
# ------------------------------------------------------------

null_tenure_condition = tenure_col.isNull()

negative_tenure_condition = tenure_col < 0

zero_tenure_condition = tenure_col == 0

positive_tenure_condition = tenure_col > 0

# Identificar inconsistências com a regra BR-001
# Identify inconsistencies with rule BR-001

inconsistent_imputation_condition = (
    imputed_flag.isNull()
    | (
        imputed_flag
        & (
            ~tenure_col.eqNullSafe(0)
            | ~total_charges_col.eqNullSafe(0)
        )
    )
)

# ------------------------------------------------------------
# Calcular métricas de qualidade e estatísticas
# Calculate quality metrics and statistics
# ------------------------------------------------------------

tenure_metrics = df_imputed.agg(

    F.count("*").alias("total_rows"),

    F.sum(
        F.when(null_tenure_condition, 1)
        .otherwise(0)
    ).alias("null_tenure"),

    F.sum(
        F.when(negative_tenure_condition, 1)
        .otherwise(0)
    ).alias("negative_tenure"),

    F.sum(
        F.when(zero_tenure_condition, 1)
        .otherwise(0)
    ).alias("zero_tenure"),

    F.sum(
        F.when(positive_tenure_condition, 1)
        .otherwise(0)
    ).alias("positive_tenure"),

    F.sum(
        F.when(
            inconsistent_imputation_condition,
            1
        ).otherwise(0)
    ).alias("inconsistent_imputations"),

    # Estatísticas descritivas
    # Descriptive statistics

    F.min(tenure_col).alias("min_tenure"),

    F.max(tenure_col).alias("max_tenure"),

    F.round(
        F.avg(tenure_col), 2
    ).alias("avg_tenure"),

    F.median(tenure_col).alias("median_tenure"),

    F.countDistinct(
        tenure_col
    ).alias("distinct_tenure")

).first().asDict()

# ------------------------------------------------------------
# Armazenar métricas para auditoria
# Store metrics for auditing
# ------------------------------------------------------------

tenure_rows = tenure_metrics["total_rows"]

null_tenure_count = tenure_metrics["null_tenure"]

negative_tenure_count = tenure_metrics["negative_tenure"]

zero_tenure_count = tenure_metrics["zero_tenure"]

positive_tenure_count = tenure_metrics["positive_tenure"]

inconsistent_tenure_imputations = (
    tenure_metrics["inconsistent_imputations"]
)

invalid_tenure_count = (
    null_tenure_count
    + negative_tenure_count
)

# ------------------------------------------------------------
# Exibir resultados da validação
# Display validation results
# ------------------------------------------------------------

print("=" * 65)
print("Tempo de permanência BR-004 / Customer tenure BR-004")
print("=" * 65)

print(f"Registros / Rows: {tenure_rows}")

print(
    f"Tipo correto / Correct type: "
    f"{tenure_type_valid}"
)

print("-" * 65)

print("Qualidade dos dados / Data quality")
print("-" * 65)

print(f"Valores nulos / Null values: {null_tenure_count}")

print(
    f"Valores negativos / Negative values: "
    f"{negative_tenure_count}"
)

print(
    f"Permanência zero / Zero tenure: "
    f"{zero_tenure_count}"
)

print(
    f"Permanência positiva / Positive tenure: "
    f"{positive_tenure_count}"
)

print(
    f"Valores inválidos / Invalid values: "
    f"{invalid_tenure_count}"
)

print(
    f"Imputações inconsistentes / Inconsistent imputations: "
    f"{inconsistent_tenure_imputations}"
)

print("-" * 65)

print("Estatísticas em meses / Statistics in months")
print("-" * 65)

print(
    f"Mínimo / Minimum: "
    f"{tenure_metrics['min_tenure']}"
)

print(
    f"Máximo / Maximum: "
    f"{tenure_metrics['max_tenure']}"
)

print(
    f"Média / Average: "
    f"{tenure_metrics['avg_tenure']}"
)

print(
    f"Mediana / Median: "
    f"{tenure_metrics['median_tenure']}"
)

print(
    f"Valores distintos / Distinct values: "
    f"{tenure_metrics['distinct_tenure']}"
)

# ------------------------------------------------------------
# Exibir registros inconsistentes
# Display inconsistent records
# ------------------------------------------------------------

if (
    invalid_tenure_count > 0
    or inconsistent_tenure_imputations > 0
):

    display(
        df_imputed
        .filter(
            null_tenure_condition
            | negative_tenure_condition
            | inconsistent_imputation_condition
        )
        .select(
            "customer_id",
            "tenure",
            "monthly_charges",
            "total_charges",
            "_total_charges_imputed"
        )
        .limit(20)
    )

# ------------------------------------------------------------
# Validar as regras de negócio
# Validate business rules
# ------------------------------------------------------------

if tenure_rows != source_rows:

    raise ValueError(
        "Divergência de registros / Row count mismatch"
    )

if invalid_tenure_count > 0:

    raise ValueError(
        "Tempo de permanência inválido / Invalid tenure"
    )

if inconsistent_tenure_imputations > 0:

    raise ValueError(
        "Inconsistência com a BR-001 / "
        "Inconsistency with BR-001"
    )

if (
    zero_tenure_count + positive_tenure_count
    != tenure_rows
):

    raise ValueError(
        "Falha na reconciliação de tenure / "
        "Tenure reconciliation failed"
    )

# Registrar o resultado da validação
# Record validation result

tenure_validated = True

print("=" * 65)
print("Status: SUCCESS")
print("=" * 65)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 12. Validação da variável alvo BR-005
# 12. Target variable validation BR-005
# ============================================================

# Inicializar o resultado da validação
# Initialize validation result

churn_validated = False

# Definir a variável alvo
# Define the target variable

target_variable = "churn"

churn_col = F.col(target_variable)

# Definir os valores permitidos
# Define allowed values

allowed_churn_values = ["Yes", "No"]

# ------------------------------------------------------------
# Validar o tipo de dado
# Validate data type
# ------------------------------------------------------------

churn_type_valid = (
    df_imputed.schema[target_variable].dataType
    == StringType()
)

if not churn_type_valid:

    raise TypeError(
        "Tipo de churn inválido / Invalid churn data type"
    )

# ------------------------------------------------------------
# Definir condições de validação
# Define validation conditions
# ------------------------------------------------------------

null_churn_condition = churn_col.isNull()

blank_churn_condition = (
    churn_col.isNotNull()
    & churn_col.rlike(r"^\s*$")
)

invalid_churn_condition = (
    churn_col.isNotNull()
    & ~churn_col.rlike(r"^\s*$")
    & ~churn_col.isin(allowed_churn_values)
)

# ------------------------------------------------------------
# Calcular métricas de qualidade e distribuição
# Calculate quality and distribution metrics
# ------------------------------------------------------------

churn_metrics = df_imputed.agg(

    F.count("*").alias("total_rows"),

    F.countDistinct(
        churn_col
    ).alias("distinct_classes"),

    F.sum(
        F.when(null_churn_condition, 1)
        .otherwise(0)
    ).alias("null_churn"),

    F.sum(
        F.when(blank_churn_condition, 1)
        .otherwise(0)
    ).alias("blank_churn"),

    F.sum(
        F.when(invalid_churn_condition, 1)
        .otherwise(0)
    ).alias("invalid_churn"),

    F.sum(
        F.when(churn_col == "Yes", 1)
        .otherwise(0)
    ).alias("churn_yes"),

    F.sum(
        F.when(churn_col == "No", 1)
        .otherwise(0)
    ).alias("churn_no")

).first().asDict()

# ------------------------------------------------------------
# Armazenar métricas para auditoria
# Store metrics for auditing
# ------------------------------------------------------------

churn_rows = churn_metrics["total_rows"]

distinct_churn_classes = churn_metrics["distinct_classes"]

null_churn_count = churn_metrics["null_churn"]

blank_churn_count = churn_metrics["blank_churn"]

unexpected_churn_count = churn_metrics["invalid_churn"]

churn_yes_count = churn_metrics["churn_yes"]

churn_no_count = churn_metrics["churn_no"]

invalid_churn_count = (
    null_churn_count
    + blank_churn_count
    + unexpected_churn_count
)

# Validar a existência de registros
# Validate record availability

if churn_rows == 0:

    raise ValueError(
        "DataFrame vazio / Empty DataFrame"
    )

# ------------------------------------------------------------
# Calcular os percentuais das classes
# Calculate class percentages
# ------------------------------------------------------------

churn_rate = round(
    (churn_yes_count / churn_rows) * 100,
    4
)

retention_rate = round(
    (churn_no_count / churn_rows) * 100,
    4
)

# ------------------------------------------------------------
# Exibir resultados da validação
# Display validation results
# ------------------------------------------------------------

print("=" * 65)
print("Variável alvo BR-005 / Target variable BR-005")
print("=" * 65)

print(f"Variável alvo / Target variable: {target_variable}")
print(f"Registros / Rows: {churn_rows}")
print(f"Tipo correto / Correct type: {churn_type_valid}")

print("-" * 65)

print("Qualidade dos dados / Data quality")
print("-" * 65)

print(
    f"Classes distintas / Distinct classes: "
    f"{distinct_churn_classes}"
)

print(f"Valores nulos / Null values: {null_churn_count}")

print(f"Valores vazios / Blank values: {blank_churn_count}")

print(
    f"Valores inesperados / Unexpected values: "
    f"{unexpected_churn_count}"
)

print(
    f"Total de valores inválidos / Total invalid values: "
    f"{invalid_churn_count}"
)

print("-" * 65)

print("Distribuição das classes / Class distribution")
print("-" * 65)

print(
    f"Cancelamentos / Churn Yes: "
    f"{churn_yes_count}"
)

print(
    f"Sem cancelamento / Churn No: "
    f"{churn_no_count}"
)

print(
    f"Taxa de churn / Churn rate: "
    f"{churn_rate}%"
)

print(
    f"Taxa de retenção / Retention rate: "
    f"{retention_rate}%"
)

# ------------------------------------------------------------
# Exibir valores inconsistentes, caso existam
# Display inconsistent values, if any
# ------------------------------------------------------------

if invalid_churn_count > 0:

    display(
        df_imputed
        .filter(
            null_churn_condition
            | blank_churn_condition
            | invalid_churn_condition
        )
        .select(
            "customer_id",
            "churn"
        )
        .limit(20)
    )

# ------------------------------------------------------------
# Validar as regras de negócio
# Validate business rules
# ------------------------------------------------------------

if churn_rows != source_rows:

    raise ValueError(
        "Divergência de registros / Row count mismatch"
    )

if invalid_churn_count > 0:

    raise ValueError(
        "Valores de churn inválidos / Invalid churn values"
    )

if distinct_churn_classes != 2:

    raise ValueError(
        "Quantidade inesperada de classes / "
        "Unexpected number of classes"
    )

if churn_yes_count + churn_no_count != churn_rows:

    raise ValueError(
        "Falha na reconciliação das classes / "
        "Class reconciliation failed"
    )

# Registrar o resultado da validação
# Record validation result

churn_validated = True

print("=" * 65)
print("Status: SUCCESS")
print("=" * 65)

# ------------------------------------------------------------
# Exibir distribuição das classes
# Display class distribution
# ------------------------------------------------------------

df_churn_distribution = (
    df_imputed
    .groupBy("churn")
    .agg(
        F.count("*").alias("customer_count")
    )
    .withColumn(
        "percentage",
        F.round(
            F.col("customer_count")
            / F.lit(churn_rows) * 100,
            4
        )
    )
    .orderBy(F.desc("customer_count"))
)

display(df_churn_distribution)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 13. Investigação das variáveis categóricas
# 13. Categorical variables profiling
# ============================================================

# Definir variáveis categóricas
# Define categorical variables

categorical_columns = [
    "gender",
    "senior_citizen",
    "partner",
    "dependents",
    "phone_service",
    "multiple_lines",
    "internet_service",
    "online_security",
    "online_backup",
    "device_protection",
    "tech_support",
    "streaming_tv",
    "streaming_movies",
    "contract",
    "paperless_billing",
    "payment_method"
]

# ------------------------------------------------------------
# Validar a existência das colunas
# Validate column availability
# ------------------------------------------------------------

missing_categorical_columns = [
    column_name
    for column_name in categorical_columns
    if column_name not in df_imputed.columns
]

if missing_categorical_columns:

    raise ValueError(
        "Colunas categóricas ausentes / "
        f"Missing categorical columns: "
        f"{missing_categorical_columns}"
    )

# ------------------------------------------------------------
# Construir estrutura para análise das categorias
# Build structure for categorical analysis
# ------------------------------------------------------------

categorical_expressions = [

    F.struct(
        F.lit(column_name).alias("column_name"),

        F.col(column_name)
        .cast("string")
        .alias("category_value")
    )

    for column_name in categorical_columns
]

# Transformar as colunas em linhas para análise
# Convert columns into rows for analysis

df_categorical_long = (

    df_imputed

    .select(
        F.explode(
            F.array(*categorical_expressions)
        ).alias("category")
    )

    .select(
        "category.column_name",
        "category.category_value"
    )
)

# ------------------------------------------------------------
# Calcular a distribuição das categorias
# Calculate category distribution
# ------------------------------------------------------------

df_categorical_distribution = (

    df_categorical_long

    .groupBy(
        "column_name",
        "category_value"
    )

    .agg(
        F.count("*").alias("record_count")
    )

    .withColumn(
        "percentage",

        F.round(
            F.col("record_count")
            / F.lit(source_rows) * 100,
            4
        )
    )

    .orderBy(
        F.asc("column_name"),
        F.desc("record_count")
    )
)

# ------------------------------------------------------------
# Construir resumo das variáveis categóricas
# Build categorical variables summary
# ------------------------------------------------------------

df_categorical_summary = (

    df_categorical_distribution

    .groupBy("column_name")

    .agg(

        F.countDistinct(
            "category_value"
        ).alias("distinct_values"),

        F.sum(
            F.when(
                F.col("category_value").isNull(),
                F.col("record_count")
            ).otherwise(0)
        ).alias("null_count"),

        F.sum(
            "record_count"
        ).alias("total_rows"),

        F.concat_ws(
            " | ",
            F.sort_array(
                F.collect_set("category_value")
            )
        ).alias("categories")
    )

    .orderBy("column_name")
)

# ------------------------------------------------------------
# Validar a reconciliação das categorias
# Validate category reconciliation
# ------------------------------------------------------------

categorical_summary_metrics = (

    df_categorical_summary

    .agg(

        F.count("*").alias("analyzed_columns"),

        F.sum("null_count")
        .alias("total_nulls"),

        F.sum(
            F.when(
                F.col("total_rows") != source_rows,
                1
            ).otherwise(0)
        ).alias("inconsistent_columns"),

        F.max("distinct_values")
        .alias("maximum_cardinality")

    )

    .first()
    .asDict()
)

# Armazenar métricas
# Store metrics

analyzed_categorical_columns = (
    categorical_summary_metrics["analyzed_columns"]
)

categorical_null_count = (
    categorical_summary_metrics["total_nulls"]
)

inconsistent_categorical_columns = (
    categorical_summary_metrics["inconsistent_columns"]
)

maximum_cardinality = (
    categorical_summary_metrics["maximum_cardinality"]
)

# ------------------------------------------------------------
# Exibir resultados da investigação
# Display profiling results
# ------------------------------------------------------------

print("=" * 65)
print("Variáveis categóricas / Categorical variables")
print("=" * 65)

print(
    f"Colunas analisadas / Analyzed columns: "
    f"{analyzed_categorical_columns}"
)

print(
    f"Valores nulos / Null values: "
    f"{categorical_null_count}"
)

print(
    f"Cardinalidade máxima / Maximum cardinality: "
    f"{maximum_cardinality}"
)

print(
    f"Colunas inconsistentes / Inconsistent columns: "
    f"{inconsistent_categorical_columns}"
)

# Validar a quantidade de colunas analisadas
# Validate analyzed column count

if analyzed_categorical_columns != len(categorical_columns):

    raise ValueError(
        "Quantidade incorreta de colunas / "
        "Incorrect column count"
    )

# Validar a reconciliação dos registros
# Validate record reconciliation

if inconsistent_categorical_columns > 0:

    raise ValueError(
        "Falha na reconciliação categórica / "
        "Categorical reconciliation failed"
    )

print("=" * 65)
print("Status: SUCCESS")
print("=" * 65)

# Exibir resumo das categorias
# Display categorical summary

display(df_categorical_summary)

# Exibir distribuição detalhada
# Display detailed distribution

display(df_categorical_distribution)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 14. Validação dos domínios categóricos BR-006
# 14. Categorical domain validation BR-006
# ============================================================

# Inicializar o resultado da validação
# Initialize validation result

categorical_domains_validated = False

# ------------------------------------------------------------
# Definir domínios reutilizáveis
# Define reusable domains
# ------------------------------------------------------------

binary_domain = [
    "Yes",
    "No"
]

internet_addon_domain = [
    "Yes",
    "No",
    "No internet service"
]

# ------------------------------------------------------------
# Definir os valores permitidos por coluna
# Define allowed values by column
# ------------------------------------------------------------

categorical_domains = {

    "gender": [
        "Female",
        "Male"
    ],

    "senior_citizen": [
        0,
        1
    ],

    "partner": binary_domain,

    "dependents": binary_domain,

    "phone_service": binary_domain,

    "multiple_lines": [
        "Yes",
        "No",
        "No phone service"
    ],

    "internet_service": [
        "DSL",
        "Fiber optic",
        "No"
    ],

    "online_security": internet_addon_domain,

    "online_backup": internet_addon_domain,

    "device_protection": internet_addon_domain,

    "tech_support": internet_addon_domain,

    "streaming_tv": internet_addon_domain,

    "streaming_movies": internet_addon_domain,

    "contract": [
        "Month-to-month",
        "One year",
        "Two year"
    ],

    "paperless_billing": binary_domain,

    "payment_method": [
        "Electronic check",
        "Mailed check",
        "Bank transfer (automatic)",
        "Credit card (automatic)"
    ]
}

# ------------------------------------------------------------
# Validar a cobertura dos domínios
# Validate domain coverage
# ------------------------------------------------------------

if set(categorical_domains) != set(categorical_columns):

    raise ValueError(
        "Cobertura incompleta dos domínios / "
        "Incomplete domain coverage"
    )

# ------------------------------------------------------------
# Construir condições de validação
# Build validation conditions
# ------------------------------------------------------------

domain_conditions = {

    column_name: (
        F.col(column_name).isNull()
        | ~F.col(column_name).isin(allowed_values)
    )

    for column_name, allowed_values
    in categorical_domains.items()
}

# ------------------------------------------------------------
# Calcular violações por coluna
# Calculate violations by column
# ------------------------------------------------------------

domain_metrics = (

    df_imputed

    .agg(
        *[
            F.sum(
                F.when(condition, 1)
                .otherwise(0)
            ).alias(column_name)

            for column_name, condition
            in domain_conditions.items()
        ]
    )

    .first()
    .asDict()
)

# ------------------------------------------------------------
# Armazenar métricas para auditoria
# Store metrics for auditing
# ------------------------------------------------------------

validated_domain_columns = len(domain_metrics)

invalid_domain_values = sum(
    domain_metrics.values()
)

invalid_domain_columns = [

    column_name

    for column_name, invalid_count
    in domain_metrics.items()

    if invalid_count > 0
]

# ------------------------------------------------------------
# Construir relatório de validação
# Build validation report
# ------------------------------------------------------------

domain_validation_results = [

    (
        column_name,
        len(categorical_domains[column_name]),
        domain_metrics[column_name],
        "SUCCESS"
        if domain_metrics[column_name] == 0
        else "FAILED"
    )

    for column_name in categorical_columns
]

df_domain_validation = spark.createDataFrame(

    domain_validation_results,

    schema=[
        "column_name",
        "allowed_categories",
        "invalid_values",
        "validation_status"
    ]
)

# ------------------------------------------------------------
# Exibir resultados
# Display results
# ------------------------------------------------------------

print("=" * 65)
print("Domínios categóricos BR-006 / Categorical domains BR-006")
print("=" * 65)

print(
    f"Colunas validadas / Validated columns: "
    f"{validated_domain_columns}"
)

print(
    f"Valores inválidos / Invalid values: "
    f"{invalid_domain_values}"
)

print(
    f"Colunas inválidas / Invalid columns: "
    f"{len(invalid_domain_columns)}"
)

print("-" * 65)

display(
    df_domain_validation.orderBy("column_name")
)

# ------------------------------------------------------------
# Exibir valores inesperados, caso existam
# Display unexpected values, if any
# ------------------------------------------------------------

if invalid_domain_values > 0:

    for column_name in invalid_domain_columns:

        print(
            f"Valores inválidos / Invalid values: "
            f"{column_name}"
        )

        display(

            df_imputed

            .filter(domain_conditions[column_name])

            .groupBy(column_name)

            .count()

            .orderBy(F.desc("count"))
        )

    raise ValueError(
        "Domínios categóricos inválidos / "
        "Invalid categorical domains"
    )

# Registrar o resultado da validação
# Record validation result

categorical_domains_validated = True

print("=" * 65)
print("Status: SUCCESS")
print("=" * 65)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 15. Consistência dos serviços de internet BR-007
# 15. Internet service consistency BR-007
# ============================================================

from functools import reduce

# Inicializar o resultado da validação
# Initialize validation result

internet_services_validated = False

# ------------------------------------------------------------
# Definir os serviços dependentes de internet
# Define internet-dependent services
# ------------------------------------------------------------

internet_service_columns = [
    "online_security",
    "online_backup",
    "device_protection",
    "tech_support",
    "streaming_tv",
    "streaming_movies"
]

# Definir a coluna principal
# Define the main service column

internet_col = F.col("internet_service")

# Identificar clientes com e sem internet
# Identify customers with and without internet

has_internet = internet_col.isin(
    "DSL",
    "Fiber optic"
)

no_internet = internet_col == "No"

# ------------------------------------------------------------
# Construir condições de inconsistência
# Build inconsistency conditions
# ------------------------------------------------------------

internet_inconsistency_conditions = {}

for service in internet_service_columns:

    service_col = F.col(service)

    # Cliente sem internet com serviço incompatível
    # Customer without internet with incompatible service

    invalid_without_internet = (
        no_internet
        & ~service_col.eqNullSafe("No internet service")
    )

    # Cliente com internet com serviço incompatível
    # Customer with internet with incompatible service

    invalid_with_internet = (
        has_internet
        & (
            service_col.isNull()
            | ~service_col.isin("Yes", "No")
        )
    )

    # Consolidar inconsistências por serviço
    # Consolidate inconsistencies by service

    internet_inconsistency_conditions[service] = (
        invalid_without_internet
        | invalid_with_internet
    )

# ------------------------------------------------------------
# Consolidar inconsistências por cliente
# Consolidate inconsistencies by customer
# ------------------------------------------------------------

any_internet_inconsistency = reduce(
    lambda condition_a, condition_b:
        condition_a | condition_b,

    internet_inconsistency_conditions.values()
)

# ------------------------------------------------------------
# Calcular métricas de consistência
# Calculate consistency metrics
# ------------------------------------------------------------

internet_metrics = df_imputed.agg(

    F.count("*").alias("total_rows"),

    F.sum(
        F.when(has_internet, 1)
        .otherwise(0)
    ).alias("with_internet"),

    F.sum(
        F.when(no_internet, 1)
        .otherwise(0)
    ).alias("without_internet"),

    F.sum(
        F.when(internet_col == "DSL", 1)
        .otherwise(0)
    ).alias("dsl_customers"),

    F.sum(
        F.when(internet_col == "Fiber optic", 1)
        .otherwise(0)
    ).alias("fiber_customers"),

    F.sum(
        F.when(any_internet_inconsistency, 1)
        .otherwise(0)
    ).alias("inconsistent_customers"),

    *[
        F.sum(
            F.when(condition, 1)
            .otherwise(0)
        ).alias(service)

        for service, condition
        in internet_inconsistency_conditions.items()
    ]

).first().asDict()

# ------------------------------------------------------------
# Armazenar métricas para auditoria
# Store metrics for auditing
# ------------------------------------------------------------

internet_rows = internet_metrics["total_rows"]

customers_with_internet = (
    internet_metrics["with_internet"]
)

customers_without_internet = (
    internet_metrics["without_internet"]
)

dsl_customers = internet_metrics["dsl_customers"]

fiber_customers = internet_metrics["fiber_customers"]

inconsistent_internet_customers = (
    internet_metrics["inconsistent_customers"]
)

internet_violations = sum(
    internet_metrics[service]
    for service in internet_service_columns
)

# ------------------------------------------------------------
# Construir relatório de consistência
# Build consistency report
# ------------------------------------------------------------

internet_validation_results = [

    (
        service,
        internet_metrics[service],
        "SUCCESS"
        if internet_metrics[service] == 0
        else "FAILED"
    )

    for service in internet_service_columns
]

df_internet_validation = spark.createDataFrame(

    internet_validation_results,

    schema=[
        "service_name",
        "inconsistent_records",
        "validation_status"
    ]
)

# ------------------------------------------------------------
# Exibir resultados
# Display results
# ------------------------------------------------------------

print("=" * 65)
print("Serviços de internet BR-007 / Internet services BR-007")
print("=" * 65)

print(f"Registros / Rows: {internet_rows}")

print(
    f"Clientes com internet / With internet: "
    f"{customers_with_internet}"
)

print(
    f"Clientes sem internet / Without internet: "
    f"{customers_without_internet}"
)

print("-" * 65)

print(f"DSL: {dsl_customers}")

print(f"Fiber optic: {fiber_customers}")

print("-" * 65)

print(
    f"Serviços analisados / Analyzed services: "
    f"{len(internet_service_columns)}"
)

print(
    f"Violações encontradas / Violations: "
    f"{internet_violations}"
)

print(
    f"Clientes inconsistentes / Inconsistent customers: "
    f"{inconsistent_internet_customers}"
)

print("-" * 65)

display(
    df_internet_validation.orderBy("service_name")
)

# ------------------------------------------------------------
# Exibir inconsistências, caso existam
# Display inconsistencies, if any
# ------------------------------------------------------------

if inconsistent_internet_customers > 0:

    display(

        df_imputed

        .filter(any_internet_inconsistency)

        .select(
            "customer_id",
            "internet_service",
            *internet_service_columns
        )

        .limit(20)
    )

# ------------------------------------------------------------
# Validar as regras de negócio
# Validate business rules
# ------------------------------------------------------------

if internet_rows != source_rows:

    raise ValueError(
        "Divergência de registros / Row count mismatch"
    )

if (
    customers_with_internet
    + customers_without_internet
    != internet_rows
):

    raise ValueError(
        "Falha na reconciliação de internet / "
        "Internet reconciliation failed"
    )

if dsl_customers + fiber_customers != customers_with_internet:

    raise ValueError(
        "Divergência entre tecnologias / "
        "Technology count mismatch"
    )

if internet_violations > 0:

    raise ValueError(
        "Serviços de internet inconsistentes / "
        "Inconsistent internet services"
    )

# Registrar o resultado da validação
# Record validation result

internet_services_validated = True

print("=" * 65)
print("Status: SUCCESS")
print("=" * 65)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 16. Consistência dos serviços de telefonia BR-008
# 16. Phone service consistency BR-008
# ============================================================

# Inicializar o resultado da validação
# Initialize validation result

phone_services_validated = False

# ------------------------------------------------------------
# Definir as colunas utilizadas
# Define the required columns
# ------------------------------------------------------------

phone_col = F.col("phone_service")

multiple_lines_col = F.col("multiple_lines")

# ------------------------------------------------------------
# Definir condições de contratação
# Define subscription conditions
# ------------------------------------------------------------

has_phone = phone_col == "Yes"

no_phone = phone_col == "No"

has_multiple_lines = multiple_lines_col == "Yes"

single_line = multiple_lines_col == "No"

# ------------------------------------------------------------
# Definir condições de inconsistência
# Define inconsistency conditions
# ------------------------------------------------------------

# Cliente sem telefonia com informação incompatível
# Customer without phone service with incompatible information

invalid_without_phone = (
    no_phone
    & ~multiple_lines_col.eqNullSafe("No phone service")
)

# Cliente com telefonia com informação incompatível
# Customer with phone service with incompatible information

invalid_with_phone = (
    has_phone
    & (
        multiple_lines_col.isNull()
        | ~multiple_lines_col.isin("Yes", "No")
    )
)

# Serviço telefônico inválido
# Invalid phone service

invalid_phone_status = (
    phone_col.isNull()
    | ~phone_col.isin("Yes", "No")
)

# Consolidar inconsistências
# Consolidate inconsistencies

any_phone_inconsistency = (
    invalid_without_phone
    | invalid_with_phone
    | invalid_phone_status
)

# ------------------------------------------------------------
# Calcular métricas de consistência
# Calculate consistency metrics
# ------------------------------------------------------------

phone_metrics = df_imputed.agg(

    F.count("*").alias("total_rows"),

    F.sum(
        F.when(has_phone, 1)
        .otherwise(0)
    ).alias("with_phone"),

    F.sum(
        F.when(no_phone, 1)
        .otherwise(0)
    ).alias("without_phone"),

    F.sum(
        F.when(
            has_phone & single_line,
            1
        ).otherwise(0)
    ).alias("single_line"),

    F.sum(
        F.when(
            has_phone & has_multiple_lines,
            1
        ).otherwise(0)
    ).alias("multiple_lines"),

    F.sum(
        F.when(
            invalid_without_phone,
            1
        ).otherwise(0)
    ).alias("invalid_without_phone"),

    F.sum(
        F.when(
            invalid_with_phone,
            1
        ).otherwise(0)
    ).alias("invalid_with_phone"),

    F.sum(
        F.when(
            invalid_phone_status,
            1
        ).otherwise(0)
    ).alias("invalid_phone_status"),

    F.sum(
        F.when(
            any_phone_inconsistency,
            1
        ).otherwise(0)
    ).alias("inconsistent_customers")

).first().asDict()

# ------------------------------------------------------------
# Armazenar métricas para auditoria
# Store metrics for auditing
# ------------------------------------------------------------

phone_rows = phone_metrics["total_rows"]

customers_with_phone = phone_metrics["with_phone"]

customers_without_phone = phone_metrics["without_phone"]

single_line_customers = phone_metrics["single_line"]

multiple_line_customers = phone_metrics["multiple_lines"]

inconsistent_phone_customers = (
    phone_metrics["inconsistent_customers"]
)

phone_violations = (
    phone_metrics["invalid_without_phone"]
    + phone_metrics["invalid_with_phone"]
    + phone_metrics["invalid_phone_status"]
)

# ------------------------------------------------------------
# Exibir resultados da validação
# Display validation results
# ------------------------------------------------------------

print("=" * 65)
print("Serviços de telefonia BR-008 / Phone services BR-008")
print("=" * 65)

print(f"Registros / Rows: {phone_rows}")

print(
    f"Clientes com telefonia / With phone service: "
    f"{customers_with_phone}"
)

print(
    f"Clientes sem telefonia / Without phone service: "
    f"{customers_without_phone}"
)

print("-" * 65)

print(
    f"Linha única / Single line: "
    f"{single_line_customers}"
)

print(
    f"Múltiplas linhas / Multiple lines: "
    f"{multiple_line_customers}"
)

print("-" * 65)

print(
    f"Inconsistências sem telefonia / "
    f"Invalid without phone: "
    f"{phone_metrics['invalid_without_phone']}"
)

print(
    f"Inconsistências com telefonia / "
    f"Invalid with phone: "
    f"{phone_metrics['invalid_with_phone']}"
)

print(
    f"Status telefônico inválido / "
    f"Invalid phone status: "
    f"{phone_metrics['invalid_phone_status']}"
)

print(
    f"Violações encontradas / Violations: "
    f"{phone_violations}"
)

print(
    f"Clientes inconsistentes / Inconsistent customers: "
    f"{inconsistent_phone_customers}"
)

# ------------------------------------------------------------
# Construir distribuição dos serviços
# Build service distribution
# ------------------------------------------------------------

df_phone_distribution = (

    df_imputed

    .groupBy(
        "phone_service",
        "multiple_lines"
    )

    .agg(
        F.count("*").alias("customer_count")
    )

    .withColumn(
        "percentage",

        F.round(
            F.col("customer_count")
            / F.lit(source_rows) * 100,
            4
        )
    )

    .orderBy(F.desc("customer_count"))
)

display(df_phone_distribution)

# ------------------------------------------------------------
# Exibir inconsistências, caso existam
# Display inconsistencies, if any
# ------------------------------------------------------------

if inconsistent_phone_customers > 0:

    display(

        df_imputed

        .filter(any_phone_inconsistency)

        .select(
            "customer_id",
            "phone_service",
            "multiple_lines"
        )

        .limit(20)
    )

# ------------------------------------------------------------
# Validar as regras de negócio
# Validate business rules
# ------------------------------------------------------------

if phone_rows != source_rows:

    raise ValueError(
        "Divergência de registros / Row count mismatch"
    )

if (
    customers_with_phone
    + customers_without_phone
    != phone_rows
):

    raise ValueError(
        "Falha na reconciliação de telefonia / "
        "Phone service reconciliation failed"
    )

if (
    single_line_customers
    + multiple_line_customers
    != customers_with_phone
):

    raise ValueError(
        "Divergência na quantidade de linhas / "
        "Phone line count mismatch"
    )

if phone_violations > 0:

    raise ValueError(
        "Serviços de telefonia inconsistentes / "
        "Inconsistent phone services"
    )

# Registrar o resultado da validação
# Record validation result

phone_services_validated = True

print("=" * 65)
print("Status: SUCCESS")
print("=" * 65)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 17. Consolidação da qualidade dos dados
# 17. Data quality gate
# ============================================================

# Inicializar o controle de qualidade
# Initialize the quality gate

quality_gate_passed = False

# ------------------------------------------------------------
# Consolidar o resultado da regra BR-001
# Consolidate BR-001 results
# ------------------------------------------------------------

imputation_validated = (
    imputed_values == typed_missing_total_charges
    and remaining_nulls == 0
    and invalid_imputations == 0
    and unexpected_missing_count == 0
    and imputed_rows == typed_rows
    and imputed_columns == typed_columns + 1
)

# ------------------------------------------------------------
# Consolidar as regras de negócio
# Consolidate business rules
# ------------------------------------------------------------

quality_rules = [

    (
        "BR-001",
        "Tratamento de valores ausentes",
        "Missing values treatment",
        imputation_validated
    ),

    (
        "BR-002",
        "Integridade da chave de negócio",
        "Business key integrity",
        business_key_validated
    ),

    (
        "BR-003",
        "Consistência monetária",
        "Monetary consistency",
        monetary_values_validated
    ),

    (
        "BR-004",
        "Tempo de permanência",
        "Customer tenure",
        tenure_validated
    ),

    (
        "BR-005",
        "Variável alvo",
        "Target variable",
        churn_validated
    ),

    (
        "BR-006",
        "Domínios categóricos",
        "Categorical domains",
        categorical_domains_validated
    ),

    (
        "BR-007",
        "Serviços de internet",
        "Internet services",
        internet_services_validated
    ),

    (
        "BR-008",
        "Serviços de telefonia",
        "Phone services",
        phone_services_validated
    )
]

# ------------------------------------------------------------
# Construir relatório de qualidade
# Build data quality report
# ------------------------------------------------------------

quality_results = [

    (
        rule_id,
        description_pt,
        description_en,
        "SUCCESS" if passed else "FAILED"
    )

    for rule_id, description_pt, description_en, passed
    in quality_rules
]

df_quality_report = spark.createDataFrame(

    quality_results,

    schema=[
        "rule_id",
        "description_pt",
        "description_en",
        "validation_status"
    ]
)

# ------------------------------------------------------------
# Calcular indicadores consolidados
# Calculate consolidated indicators
# ------------------------------------------------------------

total_quality_rules = len(quality_rules)

passed_quality_rules = sum(
    1
    for rule in quality_rules
    if rule[3]
)

failed_quality_rules = (
    total_quality_rules - passed_quality_rules
)

quality_pass_rate = round(
    passed_quality_rules / total_quality_rules * 100,
    2
)

# Identificar regras reprovadas
# Identify failed rules

failed_rule_ids = [
    rule[0]
    for rule in quality_rules
    if not rule[3]
]

# ------------------------------------------------------------
# Validar a estrutura antes dos metadados finais
# Validate structure before final metadata
# ------------------------------------------------------------

quality_rows = df_imputed.count()

quality_columns = len(df_imputed.columns)

expected_quality_columns = (
    expected_source_columns + 1
)

rows_preserved = (
    quality_rows == source_rows
)

columns_preserved = (
    quality_columns == expected_quality_columns
)

# Validar a presença das colunas esperadas
# Validate expected column availability

expected_quality_structure = (
    business_columns
    + technical_columns
    + ["_total_charges_imputed"]
)

quality_structure_valid = (
    df_imputed.columns == expected_quality_structure
)

# ------------------------------------------------------------
# Exibir relatório consolidado
# Display consolidated report
# ------------------------------------------------------------

display(
    df_quality_report.orderBy("rule_id")
)

print("=" * 65)
print("Controle de qualidade / Data quality gate")
print("=" * 65)

print(
    f"Regras avaliadas / Evaluated rules: "
    f"{total_quality_rules}"
)

print(
    f"Regras aprovadas / Passed rules: "
    f"{passed_quality_rules}"
)

print(
    f"Regras reprovadas / Failed rules: "
    f"{failed_quality_rules}"
)

print(
    f"Percentual de aprovação / Pass rate: "
    f"{quality_pass_rate}%"
)

print("-" * 65)

print(
    f"Registros de origem / Source rows: "
    f"{source_rows}"
)

print(
    f"Registros atuais / Current rows: "
    f"{quality_rows}"
)

print(
    f"Colunas esperadas / Expected columns: "
    f"{expected_quality_columns}"
)

print(
    f"Colunas encontradas / Actual columns: "
    f"{quality_columns}"
)

print(
    f"Registros preservados / Rows preserved: "
    f"{rows_preserved}"
)

print(
    f"Colunas preservadas / Columns preserved: "
    f"{columns_preserved}"
)

print(
    f"Estrutura correta / Correct structure: "
    f"{quality_structure_valid}"
)

print(
    f"Regras reprovadas / Failed rule IDs: "
    f"{failed_rule_ids}"
)

# ------------------------------------------------------------
# Aplicar o controle de qualidade
# Apply the quality gate
# ------------------------------------------------------------

if failed_quality_rules > 0:

    raise ValueError(
        f"Falha nas regras de qualidade / "
        f"Quality rule failure: {failed_rule_ids}"
    )

if not rows_preserved:

    raise ValueError(
        "Divergência de registros / Row count mismatch"
    )

if not columns_preserved:

    raise ValueError(
        "Divergência de colunas / Column count mismatch"
    )

if not quality_structure_valid:

    raise ValueError(
        "Estrutura inválida / Invalid structure"
    )

# Registrar aprovação do controle de qualidade
# Record quality gate approval

quality_gate_passed = True

quality_status = "SUCCESS"

print("=" * 65)
print(f"Quality Gate: {quality_status}")
print("=" * 65)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 18. Metadados de transformação
# 18. Transformation metadata
# ============================================================

# Verificar a aprovação do controle de qualidade
# Check quality gate approval

if not quality_gate_passed:

    raise ValueError(
        "Controle de qualidade não aprovado / "
        "Quality gate not approved"
    )

# ------------------------------------------------------------
# Definir os metadados da transformação
# Define transformation metadata
# ------------------------------------------------------------

# Gerar identificador único da execução
# Generate a unique execution identifier

transformation_id = str(uuid4())

# Registrar data e hora em UTC
# Record date and time in UTC

transformation_timestamp = datetime.now(timezone.utc)

# Definir a versão das regras de transformação
# Define transformation rules version

transformation_version = "1.0.0"

# Definir a tabela de origem
# Define the source table

transformation_source_table = bronze_table

# ------------------------------------------------------------
# Definir as colunas técnicas da transformação
# Define technical transformation columns
# ------------------------------------------------------------

transformation_columns = [
    "_transformation_id",
    "_transformation_timestamp",
    "_transformation_version",
    "_source_table"
]

# Consolidar as colunas técnicas da Silver
# Consolidate Silver technical columns

silver_technical_columns = (
    technical_columns
    + ["_total_charges_imputed"]
    + transformation_columns
)

# ------------------------------------------------------------
# Construir o DataFrame da camada Silver
# Build the Silver layer DataFrame
# ------------------------------------------------------------

df_silver = (

    df_imputed

    .withColumn(
        "_transformation_id",
        F.lit(transformation_id)
    )

    .withColumn(
        "_transformation_timestamp",
        F.lit(transformation_timestamp)
        .cast(TimestampType())
    )

    .withColumn(
        "_transformation_version",
        F.lit(transformation_version)
    )

    .withColumn(
        "_source_table",
        F.lit(transformation_source_table)
    )
)

# Organizar as colunas de negócio e técnicas
# Organize business and technical columns

df_silver = df_silver.select(
    *business_columns,
    *silver_technical_columns
)

# ------------------------------------------------------------
# Calcular indicadores estruturais
# Calculate structural indicators
# ------------------------------------------------------------

silver_rows = df_silver.count()

silver_columns = len(df_silver.columns)

silver_business_column_count = len(
    business_columns
)

silver_technical_column_count = len(
    silver_technical_columns
)

expected_silver_columns = (
    expected_quality_columns
    + len(transformation_columns)
)

# ------------------------------------------------------------
# Validar a preservação dos registros
# Validate record preservation
# ------------------------------------------------------------

if silver_rows != quality_rows:

    raise ValueError(
        "Divergência de registros / Row count mismatch"
    )

if silver_columns != expected_silver_columns:

    raise ValueError(
        "Divergência de colunas / Column count mismatch"
    )

if len(set(df_silver.columns)) != silver_columns:

    raise ValueError(
        "Colunas duplicadas / Duplicate columns"
    )

# ------------------------------------------------------------
# Exibir metadados da transformação
# Display transformation metadata
# ------------------------------------------------------------

print("=" * 65)
print("Metadados de transformação / Transformation metadata")
print("=" * 65)

print(
    f"ID da transformação / Transformation ID: "
    f"{transformation_id}"
)

print(
    f"Data UTC / UTC timestamp: "
    f"{transformation_timestamp}"
)

print(
    f"Versão / Version: "
    f"{transformation_version}"
)

print(
    f"Tabela de origem / Source table: "
    f"{transformation_source_table}"
)

print(
    f"Tabela de destino / Target table: "
    f"{silver_table}"
)

print("-" * 65)

print(f"Registros / Rows: {silver_rows}")

print(
    f"Colunas de negócio / Business columns: "
    f"{silver_business_column_count}"
)

print(
    f"Colunas técnicas / Technical columns: "
    f"{silver_technical_column_count}"
)

print(
    f"Total de colunas / Total columns: "
    f"{silver_columns}"
)

print("=" * 65)
print("Status: SUCCESS")
print("=" * 65)

# ------------------------------------------------------------
# Exibir amostra dos metadados
# Display metadata sample
# ------------------------------------------------------------

display(

    df_silver

    .select(
        "customer_id",
        "_ingestion_id",
        "_transformation_id",
        "_transformation_timestamp",
        "_transformation_version",
        "_source_table",
        "_total_charges_imputed"
    )

    .limit(5)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 19. Validação final da estrutura Silver
# 19. Final Silver layer validation
# ============================================================

from functools import reduce
from pyspark.sql.types import BooleanType

# Inicializar o resultado da validação
# Initialize validation result

silver_validation_passed = False

# Verificar o controle de qualidade
# Check the quality gate

if not quality_gate_passed:

    raise ValueError(
        "Controle de qualidade não aprovado / "
        "Quality gate not approved"
    )

# ------------------------------------------------------------
# Definir a estrutura esperada da Silver
# Define the expected Silver structure
# ------------------------------------------------------------

expected_silver_structure = (
    business_columns
    + silver_technical_columns
)

actual_silver_structure = df_silver.columns

# Identificar colunas ausentes
# Identify missing columns

missing_silver_columns = sorted(
    set(expected_silver_structure)
    - set(actual_silver_structure)
)

# Identificar colunas adicionais
# Identify unexpected columns

unexpected_silver_columns = sorted(
    set(actual_silver_structure)
    - set(expected_silver_structure)
)

# Identificar colunas duplicadas
# Identify duplicate columns

duplicate_silver_columns = sorted({

    column_name
    for column_name in actual_silver_structure
    if actual_silver_structure.count(column_name) > 1

})

# Validar a ordem das colunas
# Validate column order

silver_column_order_valid = (
    actual_silver_structure
    == expected_silver_structure
)

if not silver_column_order_valid:

    raise ValueError(
        f"Estrutura Silver inválida / Invalid Silver structure. "
        f"Missing: {missing_silver_columns}, "
        f"Unexpected: {unexpected_silver_columns}, "
        f"Duplicates: {duplicate_silver_columns}"
    )

# ------------------------------------------------------------
# Definir os tipos de dados esperados
# Define expected data types
# ------------------------------------------------------------

expected_silver_types = {

    column_name: StringType()

    for column_name in business_columns
}

# Definir tipos numéricos e técnicos
# Define numeric and technical types

expected_silver_types.update({

    "senior_citizen": IntegerType(),
    "tenure": IntegerType(),
    "monthly_charges": DecimalType(12, 2),
    "total_charges": DecimalType(12, 2),

    "_ingestion_id": StringType(),
    "_ingestion_timestamp": TimestampType(),
    "_source_file": StringType(),
    "_source_path": StringType(),
    "_load_type": StringType(),

    "_total_charges_imputed": BooleanType(),

    "_transformation_id": StringType(),
    "_transformation_timestamp": TimestampType(),
    "_transformation_version": StringType(),
    "_source_table": StringType()

})

# Identificar divergências de tipos
# Identify data type mismatches

silver_type_mismatches = [

    (
        column_name,
        expected_type.simpleString(),
        df_silver.schema[column_name]
        .dataType.simpleString()
    )

    for column_name, expected_type
    in expected_silver_types.items()

    if (
        df_silver.schema[column_name].dataType
        != expected_type
    )
]

silver_schema_matches = (
    len(silver_type_mismatches) == 0
)

if not silver_schema_matches:

    raise TypeError(
        f"Tipos incompatíveis / Type mismatches: "
        f"{silver_type_mismatches}"
    )

# ------------------------------------------------------------
# Validar a integridade dos metadados
# Validate metadata integrity
# ------------------------------------------------------------

# Identificar metadados nulos
# Identify null metadata

null_metadata_condition = reduce(

    lambda condition_a, condition_b:
        condition_a | condition_b,

    [
        F.col(column_name).isNull()

        for column_name in silver_technical_columns
    ]
)

# Identificar metadados textuais vazios
# Identify blank text metadata

blank_metadata_condition = reduce(

    lambda condition_a, condition_b:
        condition_a | condition_b,

    [
        F.col(column_name).rlike(r"^\s*$")

        for column_name in silver_technical_columns

        if isinstance(
            df_silver.schema[column_name].dataType,
            StringType
        )
    ]
)

# Validar os metadados da execução atual
# Validate current execution metadata

invalid_transformation_condition = (

    ~F.col("_transformation_id")
    .eqNullSafe(transformation_id)

    | ~F.col("_transformation_timestamp")
    .eqNullSafe(F.lit(transformation_timestamp))

    | ~F.col("_transformation_version")
    .eqNullSafe(transformation_version)

    | ~F.col("_source_table")
    .eqNullSafe(bronze_table)

    | ~F.col("_load_type")
    .eqNullSafe(load_type)
)

# Consolidar inconsistências
# Consolidate inconsistencies

invalid_silver_metadata_condition = (

    null_metadata_condition
    | blank_metadata_condition
    | invalid_transformation_condition
)

# ------------------------------------------------------------
# Calcular indicadores finais
# Calculate final indicators
# ------------------------------------------------------------

silver_validation_metrics = df_silver.agg(

    F.count("*").alias("total_rows"),

    F.countDistinct(
        "customer_id"
    ).alias("distinct_customers"),

    F.countDistinct(
        "_ingestion_id"
    ).alias("ingestion_ids"),

    F.countDistinct(
        "_transformation_id"
    ).alias("transformation_ids"),

    F.sum(
        F.when(
            invalid_silver_metadata_condition,
            1
        ).otherwise(0)
    ).alias("invalid_metadata"),

    F.sum(
        F.when(
            F.col("_total_charges_imputed"),
            1
        ).otherwise(0)
    ).alias("imputed_records")

).first().asDict()

# Armazenar métricas para auditoria
# Store metrics for auditing

validated_silver_rows = (
    silver_validation_metrics["total_rows"]
)

validated_silver_columns = len(df_silver.columns)

silver_distinct_customers = (
    silver_validation_metrics["distinct_customers"]
)

silver_ingestion_ids = (
    silver_validation_metrics["ingestion_ids"]
)

silver_transformation_ids = (
    silver_validation_metrics["transformation_ids"]
)

invalid_silver_metadata_rows = (
    silver_validation_metrics["invalid_metadata"]
)

silver_imputed_records = (
    silver_validation_metrics["imputed_records"]
)

# ------------------------------------------------------------
# Reconciliar os dados antes e depois dos metadados
# Reconcile data before and after adding metadata
# ------------------------------------------------------------

comparison_columns = df_imputed.columns

df_silver_comparison = df_silver.select(
    *comparison_columns
)

silver_missing_records = (

    df_imputed
    .exceptAll(df_silver_comparison)
    .count()
)

silver_unexpected_records = (

    df_silver_comparison
    .exceptAll(df_imputed)
    .count()
)

# ------------------------------------------------------------
# Exibir resultados da validação
# Display validation results
# ------------------------------------------------------------

print("=" * 65)
print("Validação final Silver / Final Silver validation")
print("=" * 65)

print(f"Registros / Rows: {validated_silver_rows}")

print(
    f"Clientes distintos / Distinct customers: "
    f"{silver_distinct_customers}"
)

print(
    f"Colunas / Columns: "
    f"{validated_silver_columns}"
)

print("-" * 65)

print(
    f"Colunas ausentes / Missing columns: "
    f"{missing_silver_columns}"
)

print(
    f"Colunas adicionais / Unexpected columns: "
    f"{unexpected_silver_columns}"
)

print(
    f"Colunas duplicadas / Duplicate columns: "
    f"{duplicate_silver_columns}"
)

print(
    f"Ordem correta / Correct order: "
    f"{silver_column_order_valid}"
)

print(
    f"Schema correspondente / Schema matches: "
    f"{silver_schema_matches}"
)

print(
    f"Tipos divergentes / Type mismatches: "
    f"{silver_type_mismatches}"
)

print("-" * 65)

print(
    f"IDs de ingestão / Ingestion IDs: "
    f"{silver_ingestion_ids}"
)

print(
    f"IDs de transformação / Transformation IDs: "
    f"{silver_transformation_ids}"
)

print(
    f"Metadados inválidos / Invalid metadata: "
    f"{invalid_silver_metadata_rows}"
)

print(
    f"Registros imputados / Imputed records: "
    f"{silver_imputed_records}"
)

print("-" * 65)

print(
    f"Registros ausentes / Missing records: "
    f"{silver_missing_records}"
)

print(
    f"Registros adicionais / Unexpected records: "
    f"{silver_unexpected_records}"
)

# ------------------------------------------------------------
# Aplicar controles finais
# Apply final controls
# ------------------------------------------------------------

if validated_silver_rows != source_rows:

    raise ValueError(
        "Divergência de registros / Row count mismatch"
    )

if validated_silver_columns != expected_silver_columns:

    raise ValueError(
        "Divergência de colunas / Column count mismatch"
    )

if silver_distinct_customers != validated_silver_rows:

    raise ValueError(
        "Falha na unicidade / Uniqueness validation failed"
    )

if invalid_silver_metadata_rows > 0:

    raise ValueError(
        "Metadados inválidos / Invalid metadata"
    )

if silver_transformation_ids != 1:

    raise ValueError(
        "ID de transformação inconsistente / "
        "Inconsistent transformation ID"
    )

if silver_imputed_records != imputed_values:

    raise ValueError(
        "Divergência nas imputações / "
        "Imputation count mismatch"
    )

if (
    silver_missing_records > 0
    or silver_unexpected_records > 0
):

    raise ValueError(
        "Falha na reconciliação / "
        "Data reconciliation failed"
    )

# Registrar aprovação
# Record validation approval

silver_validation_passed = True

print("=" * 65)
print("Status: SUCCESS")
print("=" * 65)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 20. Controle de reprocessamento e idempotência
# 20. Reprocessing control and idempotency
# ============================================================

# Verificar a aprovação das validações anteriores
# Check previous validation approvals

if not quality_gate_passed or not silver_validation_passed:

    raise ValueError(
        "Validações anteriores não aprovadas / "
        "Previous validations not approved"
    )

# ------------------------------------------------------------
# Definir metadados dinâmicos
# Define dynamic metadata
# ------------------------------------------------------------

dynamic_metadata_columns = [
    "_transformation_id",
    "_transformation_timestamp"
]

# Definir colunas utilizadas na comparação
# Define columns used for comparison

silver_comparison_columns = [

    column_name

    for column_name in df_silver.columns

    if column_name not in dynamic_metadata_columns
]

# Validar a quantidade de colunas comparáveis
# Validate comparable column count

expected_comparison_columns = (
    expected_silver_columns
    - len(dynamic_metadata_columns)
)

if (
    len(silver_comparison_columns)
    != expected_comparison_columns
):

    raise ValueError(
        "Quantidade inválida de colunas comparáveis / "
        "Invalid comparable column count"
    )

# ------------------------------------------------------------
# Verificar a existência da tabela Silver
# Check Silver table availability
# ------------------------------------------------------------

silver_table_exists = spark.catalog.tableExists(
    silver_table
)

# Inicializar variáveis de controle
# Initialize control variables

existing_silver_rows = 0

existing_silver_columns = 0

existing_silver_schema_matches = None

silver_data_matches = None

silver_missing_in_target = None

silver_unexpected_in_target = None

transformation_action = None

reprocessing_control_passed = False

# ------------------------------------------------------------
# Cenário 1 — Tabela inexistente
# Scenario 1 — Table does not exist
# ------------------------------------------------------------

if not silver_table_exists:

    transformation_action = "CREATE"

# ------------------------------------------------------------
# Cenário 2 — Tabela existente
# Scenario 2 — Existing table
# ------------------------------------------------------------

else:

    # Ler a tabela Silver existente
    # Read the existing Silver table

    df_existing_silver = spark.table(
        silver_table
    )

    existing_silver_rows = (
        df_existing_silver.count()
    )

    existing_silver_columns = len(
        df_existing_silver.columns
    )

    # Comparar nomes, ordem e tipos das colunas
    # Compare column names, order and data types

    incoming_silver_schema = [

        (
            field.name,
            field.dataType.simpleString()
        )

        for field in df_silver.schema.fields
    ]

    existing_silver_schema = [

        (
            field.name,
            field.dataType.simpleString()
        )

        for field in df_existing_silver.schema.fields
    ]

    existing_silver_schema_matches = (
        incoming_silver_schema
        == existing_silver_schema
    )

    # --------------------------------------------------------
    # Verificar compatibilidade estrutural
    # Check structural compatibility
    # --------------------------------------------------------

    if not existing_silver_schema_matches:

        transformation_action = "SCHEMA_MISMATCH"

    else:

        # Selecionar as colunas comparáveis
        # Select comparable columns

        df_silver_incoming_comparison = (
            df_silver
            .select(*silver_comparison_columns)
        )

        df_silver_existing_comparison = (
            df_existing_silver
            .select(*silver_comparison_columns)
        )

        # ----------------------------------------------------
        # Identificar registros ausentes no destino
        # Identify missing records in the target
        # ----------------------------------------------------

        silver_missing_in_target = (

            df_silver_incoming_comparison

            .exceptAll(
                df_silver_existing_comparison
            )

            .count()
        )

        # ----------------------------------------------------
        # Identificar registros adicionais no destino
        # Identify unexpected records in the target
        # ----------------------------------------------------

        silver_unexpected_in_target = (

            df_silver_existing_comparison

            .exceptAll(
                df_silver_incoming_comparison
            )

            .count()
        )

        # Consolidar o resultado da comparação
        # Consolidate comparison results

        silver_data_matches = (

            existing_silver_rows == silver_rows

            and silver_missing_in_target == 0

            and silver_unexpected_in_target == 0
        )

        # Definir a ação de processamento
        # Define the processing action

        if silver_data_matches:

            transformation_action = "SKIP"

        else:

            transformation_action = "UPDATE_REQUIRED"

# ------------------------------------------------------------
# Exibir resultados do controle
# Display control results
# ------------------------------------------------------------

print("=" * 70)
print("Controle de reprocessamento / Reprocessing control")
print("=" * 70)

print(f"Tabela / Table: {silver_table}")

print(
    f"Tabela existente / Table exists: "
    f"{silver_table_exists}"
)

print("-" * 70)

print(
    f"Registros existentes / Existing rows: "
    f"{existing_silver_rows}"
)

print(
    f"Registros recebidos / Incoming rows: "
    f"{silver_rows}"
)

print(
    f"Colunas existentes / Existing columns: "
    f"{existing_silver_columns}"
)

print(
    f"Colunas recebidas / Incoming columns: "
    f"{silver_columns}"
)

print("-" * 70)

print(
    f"Colunas comparáveis / Comparable columns: "
    f"{len(silver_comparison_columns)}"
)

print(
    f"Metadados dinâmicos excluídos / "
    f"Excluded dynamic metadata: "
    f"{len(dynamic_metadata_columns)}"
)

print(
    f"Schema correspondente / Schema matches: "
    f"{existing_silver_schema_matches}"
)

print(
    f"Registros ausentes / Missing records: "
    f"{silver_missing_in_target}"
)

print(
    f"Registros adicionais / Unexpected records: "
    f"{silver_unexpected_in_target}"
)

print(
    f"Dados correspondentes / Data matches: "
    f"{silver_data_matches}"
)

print("-" * 70)

print(
    f"Ação de transformação / Transformation action: "
    f"{transformation_action}"
)

# ------------------------------------------------------------
# Aplicar controles de segurança
# Apply processing safeguards
# ------------------------------------------------------------

if transformation_action == "SCHEMA_MISMATCH":

    raise ValueError(
        "Estrutura Silver incompatível / "
        "Incompatible Silver structure"
    )

if transformation_action == "UPDATE_REQUIRED":

    raise ValueError(
        "Alterações identificadas. Revisão necessária / "
        "Changes detected. Review required"
    )

if transformation_action not in ["CREATE", "SKIP"]:

    raise ValueError(
        "Ação de transformação inválida / "
        "Invalid transformation action"
    )

# Registrar aprovação do controle
# Record control approval

reprocessing_control_passed = True

print("=" * 70)
print("Status: SUCCESS")
print("=" * 70)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 21. Persistência da camada Silver em Delta Lake
# 21. Silver layer persistence in Delta Lake
# ============================================================

# Inicializar variáveis de controle
# Initialize control variables

silver_write_status = "NOT_STARTED"

silver_rows_written = 0

silver_write_completed = False

# ------------------------------------------------------------
# Validar os controles anteriores
# Validate previous controls
# ------------------------------------------------------------

if not quality_gate_passed:

    raise ValueError(
        "Controle de qualidade não aprovado / "
        "Quality gate not approved"
    )

if not silver_validation_passed:

    raise ValueError(
        "Validação Silver não aprovada / "
        "Silver validation not approved"
    )

if not reprocessing_control_passed:

    raise ValueError(
        "Controle de reprocessamento não aprovado / "
        "Reprocessing control not approved"
    )

# ------------------------------------------------------------
# Verificar novamente a existência da tabela
# Recheck table availability
# ------------------------------------------------------------

silver_table_exists_before_write = (
    spark.catalog.tableExists(silver_table)
)

# ------------------------------------------------------------
# Cenário 1 — Criação da tabela Silver
# Scenario 1 — Silver table creation
# ------------------------------------------------------------

if transformation_action == "CREATE":

    # Impedir sobrescrita acidental
    # Prevent accidental overwrite

    if silver_table_exists_before_write:

        raise ValueError(
            "A tabela já existe. Reexecute o controle "
            "de reprocessamento / "
            "Table already exists. Rerun reprocessing control"
        )

    print(
        "Criando tabela Silver / "
        "Creating Silver table"
    )

    # Gravar os dados em formato Delta Lake
    # Write data in Delta Lake format

    (
        df_silver.write

        .format("delta")

        .mode("errorifexists")

        .saveAsTable(silver_table)
    )

    # Registrar resultado da operação
    # Record operation result

    silver_write_status = "CREATED"

    silver_rows_written = silver_rows

# ------------------------------------------------------------
# Cenário 2 — Dados já processados
# Scenario 2 — Data already processed
# ------------------------------------------------------------

elif transformation_action == "SKIP":

    # Confirmar a existência da tabela
    # Confirm table availability

    if not silver_table_exists_before_write:

        raise ValueError(
            "Tabela Silver não encontrada / "
            "Silver table not found"
        )

    # Confirmar a comparação anterior
    # Confirm previous comparison

    if silver_data_matches is not True:

        raise ValueError(
            "Dados não reconciliados / "
            "Data not reconciled"
        )

    print(
        "Dados já processados. Gravação ignorada / "
        "Data already processed. Write skipped"
    )

    silver_write_status = "SKIPPED"

    silver_rows_written = 0

# ------------------------------------------------------------
# Cenário 3 — Ação não autorizada
# Scenario 3 — Unauthorized action
# ------------------------------------------------------------

else:

    raise ValueError(
        f"Ação de transformação inválida / "
        f"Invalid transformation action: "
        f"{transformation_action}"
    )

# ------------------------------------------------------------
# Confirmar a existência da tabela após a operação
# Confirm table availability after operation
# ------------------------------------------------------------

silver_table_exists_after_write = (
    spark.catalog.tableExists(silver_table)
)

if not silver_table_exists_after_write:

    raise RuntimeError(
        "Tabela Silver indisponível após a operação / "
        "Silver table unavailable after operation"
    )

# Registrar conclusão da operação
# Record operation completion

silver_write_completed = True

# ------------------------------------------------------------
# Exibir resultados da persistência
# Display persistence results
# ------------------------------------------------------------

print("=" * 70)
print("Persistência Silver / Silver persistence")
print("=" * 70)

print(f"Tabela / Table: {silver_table}")

print("Formato / Format: DELTA")

print(
    f"Tipo de carga / Load type: "
    f"{load_type}"
)

print(
    f"Versão / Version: "
    f"{transformation_version}"
)

print("-" * 70)

print(
    f"Ação / Action: "
    f"{transformation_action}"
)

print(
    f"Status da gravação / Write status: "
    f"{silver_write_status}"
)

print(
    f"Registros recebidos / Incoming rows: "
    f"{silver_rows}"
)

print(
    f"Registros enviados para gravação / Rows submitted: "
    f"{silver_rows_written}"
)

print(
    f"Colunas / Columns: "
    f"{silver_columns}"
)

print("-" * 70)

print(
    f"Tabela existente antes / Table existed before: "
    f"{silver_table_exists_before_write}"
)

print(
    f"Tabela existente depois / Table exists after: "
    f"{silver_table_exists_after_write}"
)

print(
    f"Operação concluída / Operation completed: "
    f"{silver_write_completed}"
)

print("=" * 70)
print("Status: SUCCESS")
print("=" * 70)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 22. Reconciliação dos dados persistidos na Silver
# 22. Silver post-write data reconciliation
# ============================================================

# Inicializar o resultado da reconciliação
# Initialize reconciliation result

silver_reconciliation_passed = False

silver_reconciliation_status = "PENDING"

# ------------------------------------------------------------
# Verificar a conclusão da persistência
# Check persistence completion
# ------------------------------------------------------------

if not silver_write_completed:

    raise RuntimeError(
        "Persistência não concluída / "
        "Persistence not completed"
    )

if not spark.catalog.tableExists(silver_table):

    raise ValueError(
        "Tabela Silver não encontrada / "
        "Silver table not found"
    )

# ------------------------------------------------------------
# Atualizar o catálogo e reler a tabela Silver
# Refresh the catalog and reload the Silver table
# ------------------------------------------------------------

spark.catalog.refreshTable(silver_table)

df_silver_persisted = spark.table(silver_table)

# ------------------------------------------------------------
# Calcular métricas dos dados persistidos
# Calculate persisted data metrics
# ------------------------------------------------------------

persisted_silver_metrics = df_silver_persisted.agg(

    F.count("*").alias("total_rows"),

    F.countDistinct(
        "customer_id"
    ).alias("distinct_customers"),

    F.countDistinct(
        "_ingestion_id"
    ).alias("ingestion_ids"),

    F.countDistinct(
        "_transformation_id"
    ).alias("transformation_ids"),

    F.sum(
        F.when(
            F.col("_total_charges_imputed"),
            1
        ).otherwise(0)
    ).alias("imputed_records"),

    F.sum(
        F.when(
            F.col("total_charges").isNull(),
            1
        ).otherwise(0)
    ).alias("null_total_charges"),

    F.sum(
        F.when(
            F.col("_transformation_id").isNull()
            | F.col("_transformation_timestamp").isNull(),
            1
        ).otherwise(0)
    ).alias("invalid_transformation_metadata")

).first().asDict()

# Armazenar métricas para auditoria
# Store metrics for auditing

persisted_silver_rows = (
    persisted_silver_metrics["total_rows"]
)

persisted_silver_columns = len(
    df_silver_persisted.columns
)

persisted_distinct_customers = (
    persisted_silver_metrics["distinct_customers"]
)

persisted_ingestion_ids = (
    persisted_silver_metrics["ingestion_ids"]
)

persisted_transformation_ids = (
    persisted_silver_metrics["transformation_ids"]
)

persisted_imputed_records = (
    persisted_silver_metrics["imputed_records"]
)

persisted_null_total_charges = (
    persisted_silver_metrics["null_total_charges"]
)

persisted_invalid_metadata = (
    persisted_silver_metrics[
        "invalid_transformation_metadata"
    ]
)

# ------------------------------------------------------------
# Calcular diferenças estruturais
# Calculate structural differences
# ------------------------------------------------------------

silver_row_difference = (
    persisted_silver_rows - silver_rows
)

silver_column_difference = (
    persisted_silver_columns - silver_columns
)

# Comparar nomes, ordem e tipos das colunas
# Compare column names, order and data types

expected_persisted_schema = [

    (
        field.name,
        field.dataType.simpleString()
    )

    for field in df_silver.schema.fields
]

actual_persisted_schema = [

    (
        field.name,
        field.dataType.simpleString()
    )

    for field in df_silver_persisted.schema.fields
]

persisted_silver_schema_matches = (
    expected_persisted_schema
    == actual_persisted_schema
)

# Interromper em caso de divergência estrutural
# Stop if a structural mismatch is detected

if not persisted_silver_schema_matches:

    raise ValueError(
        "Schema persistido incompatível / "
        "Persisted schema mismatch"
    )

# ------------------------------------------------------------
# Definir estratégia de reconciliação
# Define reconciliation strategy
# ------------------------------------------------------------

if transformation_action == "CREATE":

    # Comparar todas as colunas
    # Compare all columns

    reconciliation_columns = df_silver.columns

elif transformation_action == "SKIP":

    # Excluir metadados dinâmicos da nova execução
    # Exclude dynamic metadata from the new execution

    reconciliation_columns = silver_comparison_columns

else:

    raise ValueError(
        "Ação inválida para reconciliação / "
        "Invalid reconciliation action"
    )

# ------------------------------------------------------------
# Selecionar os dados para comparação
# Select data for comparison
# ------------------------------------------------------------

df_expected_silver = df_silver.select(
    *reconciliation_columns
)

df_actual_silver = df_silver_persisted.select(
    *reconciliation_columns
)

# ------------------------------------------------------------
# Identificar registros ausentes no destino
# Identify missing records in the target
# ------------------------------------------------------------

missing_persisted_records = (

    df_expected_silver

    .exceptAll(df_actual_silver)

    .count()
)

# ------------------------------------------------------------
# Identificar registros adicionais no destino
# Identify unexpected records in the target
# ------------------------------------------------------------

unexpected_persisted_records = (

    df_actual_silver

    .exceptAll(df_expected_silver)

    .count()
)

# ------------------------------------------------------------
# Exibir resultados da reconciliação
# Display reconciliation results
# ------------------------------------------------------------

print("=" * 70)
print("Reconciliação Silver / Silver reconciliation")
print("=" * 70)

print(f"Tabela / Table: {silver_table}")

print(
    f"Ação / Action: "
    f"{transformation_action}"
)

print("-" * 70)

print(
    f"Registros esperados / Expected rows: "
    f"{silver_rows}"
)

print(
    f"Registros persistidos / Persisted rows: "
    f"{persisted_silver_rows}"
)

print(
    f"Diferença de registros / Row difference: "
    f"{silver_row_difference}"
)

print(
    f"Clientes distintos / Distinct customers: "
    f"{persisted_distinct_customers}"
)

print("-" * 70)

print(
    f"Colunas esperadas / Expected columns: "
    f"{silver_columns}"
)

print(
    f"Colunas persistidas / Persisted columns: "
    f"{persisted_silver_columns}"
)

print(
    f"Diferença de colunas / Column difference: "
    f"{silver_column_difference}"
)

print(
    f"Schema correspondente / Schema matches: "
    f"{persisted_silver_schema_matches}"
)

print(
    f"Colunas comparadas / Compared columns: "
    f"{len(reconciliation_columns)}"
)

print("-" * 70)

print(
    f"IDs de ingestão / Ingestion IDs: "
    f"{persisted_ingestion_ids}"
)

print(
    f"IDs de transformação / Transformation IDs: "
    f"{persisted_transformation_ids}"
)

print(
    f"Registros imputados / Imputed records: "
    f"{persisted_imputed_records}"
)

print(
    f"TotalCharges nulos / Null TotalCharges: "
    f"{persisted_null_total_charges}"
)

print(
    f"Metadados inválidos / Invalid metadata: "
    f"{persisted_invalid_metadata}"
)

print("-" * 70)

print(
    f"Registros ausentes / Missing records: "
    f"{missing_persisted_records}"
)

print(
    f"Registros adicionais / Unexpected records: "
    f"{unexpected_persisted_records}"
)

# ------------------------------------------------------------
# Aplicar controles de reconciliação
# Apply reconciliation controls
# ------------------------------------------------------------

if silver_row_difference != 0:

    raise ValueError(
        "Divergência de registros / Row count mismatch"
    )

if silver_column_difference != 0:

    raise ValueError(
        "Divergência de colunas / Column count mismatch"
    )

if persisted_distinct_customers != silver_rows:

    raise ValueError(
        "Divergência de clientes / Customer count mismatch"
    )

if persisted_imputed_records != imputed_values:

    raise ValueError(
        "Divergência nas imputações / "
        "Imputation count mismatch"
    )

if persisted_null_total_charges > 0:

    raise ValueError(
        "Valores monetários nulos / Null monetary values"
    )

if persisted_invalid_metadata > 0:

    raise ValueError(
        "Metadados inválidos / Invalid metadata"
    )

if persisted_transformation_ids != 1:

    raise ValueError(
        "Identificadores de transformação inconsistentes / "
        "Inconsistent transformation identifiers"
    )

if (
    missing_persisted_records > 0
    or unexpected_persisted_records > 0
):

    raise ValueError(
        "Falha na reconciliação Silver / "
        "Silver reconciliation failed"
    )

# Registrar aprovação da reconciliação
# Record reconciliation approval

silver_reconciliation_passed = True

silver_reconciliation_status = "SUCCESS"

print("=" * 70)
print(f"Status: {silver_reconciliation_status}")
print("=" * 70)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 23. Construção do registro de auditoria da transformação
# 23. Transformation audit record creation
# ============================================================

# Verificar a aprovação da reconciliação
# Check reconciliation approval

if not silver_reconciliation_passed:

    raise ValueError(
        "Reconciliação não aprovada / "
        "Reconciliation not approved"
    )

if not quality_gate_passed:

    raise ValueError(
        "Controle de qualidade não aprovado / "
        "Quality gate not approved"
    )

# ------------------------------------------------------------
# Recuperar identificadores persistidos
# Retrieve persisted identifiers
# ------------------------------------------------------------

persisted_identifiers = (

    df_silver_persisted

    .select(
        "_ingestion_id",
        "_transformation_id"
    )

    .distinct()

    .limit(2)

    .collect()
)

# Validar a origem única desta carga completa
# Validate the single source of this full load

if len(persisted_identifiers) != 1:

    raise ValueError(
        "Identificadores de origem inconsistentes / "
        "Inconsistent source identifiers"
    )

source_ingestion_id = (
    persisted_identifiers[0]["_ingestion_id"]
)

persisted_transformation_id = (
    persisted_identifiers[0]["_transformation_id"]
)

# Validar identificadores obrigatórios
# Validate required identifiers

if not source_ingestion_id or not persisted_transformation_id:

    raise ValueError(
        "Identificadores ausentes / "
        "Missing identifiers"
    )

# Validar o identificador da carga inicial
# Validate initial load identifier

if (
    transformation_action == "CREATE"
    and persisted_transformation_id != transformation_id
):

    raise ValueError(
        "Identificador de transformação divergente / "
        "Transformation identifier mismatch"
    )

# ------------------------------------------------------------
# Definir data e hora da auditoria
# Define audit date and time
# ------------------------------------------------------------

transformation_audit_timestamp = datetime.now(
    timezone.utc
)

# ------------------------------------------------------------
# Definir o esquema explícito da auditoria
# Define the explicit audit schema
# ------------------------------------------------------------

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    IntegerType,
    DoubleType,
    TimestampType,
    BooleanType
)

transformation_audit_schema = StructType([

    # Identificação e rastreabilidade
    # Identification and traceability

    StructField("transformation_id", StringType(), False),
    StructField("source_ingestion_id", StringType(), False),
    StructField("persisted_transformation_id", StringType(), False),
    StructField("transformation_timestamp", TimestampType(), False),
    StructField("audit_timestamp", TimestampType(), False),
    StructField("transformation_version", StringType(), False),
    StructField("dataset_name", StringType(), False),
    StructField("source_table", StringType(), False),
    StructField("target_table", StringType(), False),

    # Controle de processamento
    # Processing control

    StructField("load_type", StringType(), False),
    StructField("transformation_action", StringType(), False),
    StructField("write_status", StringType(), False),

    # Indicadores estruturais
    # Structural indicators

    StructField("source_rows", LongType(), False),
    StructField("transformed_rows", LongType(), False),
    StructField("rows_written", LongType(), False),
    StructField("persisted_rows", LongType(), False),
    StructField("source_columns", IntegerType(), False),
    StructField("target_columns", IntegerType(), False),
    StructField("business_columns", IntegerType(), False),
    StructField("technical_columns", IntegerType(), False),
    StructField("distinct_customers", LongType(), False),

    # Indicadores de qualidade
    # Data quality indicators

    StructField("missing_values_before", LongType(), False),
    StructField("imputed_values", LongType(), False),
    StructField("missing_values_after", LongType(), False),
    StructField("invalid_customer_ids", LongType(), False),
    StructField("duplicate_customer_ids", LongType(), False),
    StructField("conversion_errors", LongType(), False),
    StructField("invalid_domain_values", LongType(), False),
    StructField("internet_violations", LongType(), False),
    StructField("phone_violations", LongType(), False),

    # Regras de negócio
    # Business rules

    StructField("total_quality_rules", IntegerType(), False),
    StructField("passed_quality_rules", IntegerType(), False),
    StructField("failed_quality_rules", IntegerType(), False),
    StructField("quality_pass_rate", DoubleType(), False),
    StructField("quality_status", StringType(), False),

    # Reconciliação
    # Reconciliation

    StructField("compared_columns", IntegerType(), False),
    StructField("schema_matches", BooleanType(), False),
    StructField("missing_records", LongType(), False),
    StructField("unexpected_records", LongType(), False),
    StructField("reconciliation_status", StringType(), False)

])

# ------------------------------------------------------------
# Construir o registro de auditoria
# Build the audit record
# ------------------------------------------------------------

transformation_audit_record = {

    # Identificação e rastreabilidade
    # Identification and traceability

    "transformation_id": transformation_id,
    "source_ingestion_id": source_ingestion_id,
    "persisted_transformation_id": persisted_transformation_id,
    "transformation_timestamp": transformation_timestamp,
    "audit_timestamp": transformation_audit_timestamp,
    "transformation_version": transformation_version,
    "dataset_name": dataset_name,
    "source_table": bronze_table,
    "target_table": silver_table,

    # Controle de processamento
    # Processing control

    "load_type": load_type,
    "transformation_action": transformation_action,
    "write_status": silver_write_status,

    # Indicadores estruturais
    # Structural indicators

    "source_rows": source_rows,
    "transformed_rows": silver_rows,
    "rows_written": silver_rows_written,
    "persisted_rows": persisted_silver_rows,
    "source_columns": expected_source_columns,
    "target_columns": persisted_silver_columns,
    "business_columns": silver_business_column_count,
    "technical_columns": silver_technical_column_count,
    "distinct_customers": persisted_distinct_customers,

    # Indicadores de qualidade
    # Data quality indicators

    "missing_values_before": typed_missing_total_charges,
    "imputed_values": imputed_values,
    "missing_values_after": remaining_nulls,
    "invalid_customer_ids": invalid_customer_ids,
    "duplicate_customer_ids": duplicate_customer_ids,
    "conversion_errors": total_conversion_errors,
    "invalid_domain_values": invalid_domain_values,
    "internet_violations": internet_violations,
    "phone_violations": phone_violations,

    # Regras de negócio
    # Business rules

    "total_quality_rules": total_quality_rules,
    "passed_quality_rules": passed_quality_rules,
    "failed_quality_rules": failed_quality_rules,
    "quality_pass_rate": float(quality_pass_rate),
    "quality_status": quality_status,

    # Reconciliação
    # Reconciliation

    "compared_columns": len(reconciliation_columns),
    "schema_matches": persisted_silver_schema_matches,
    "missing_records": missing_persisted_records,
    "unexpected_records": unexpected_persisted_records,
    "reconciliation_status": silver_reconciliation_status

}

# ------------------------------------------------------------
# Validar correspondência entre registro e esquema
# Validate record and schema alignment
# ------------------------------------------------------------

audit_schema_fields = {
    field.name
    for field in transformation_audit_schema.fields
}

if set(transformation_audit_record) != audit_schema_fields:

    raise ValueError(
        "Registro de auditoria incompatível / "
        "Incompatible audit record"
    )

# ------------------------------------------------------------
# Criar o DataFrame de auditoria
# Create the audit DataFrame
# ------------------------------------------------------------

df_transformation_audit = spark.createDataFrame(

    [transformation_audit_record],

    schema=transformation_audit_schema
)

# ------------------------------------------------------------
# Validar o registro de auditoria
# Validate the audit record
# ------------------------------------------------------------

transformation_audit_rows = (
    df_transformation_audit.count()
)

transformation_audit_columns = (
    len(df_transformation_audit.columns)
)

if transformation_audit_rows != 1:

    raise ValueError(
        "Quantidade inválida de registros de auditoria / "
        "Invalid audit record count"
    )

# ------------------------------------------------------------
# Exibir resultado da construção
# Display audit record creation results
# ------------------------------------------------------------

print("=" * 70)
print("Auditoria da transformação / Transformation audit")
print("=" * 70)

print(f"Tabela de auditoria / Audit table: {audit_table}")

print(
    f"Registros / Rows: "
    f"{transformation_audit_rows}"
)

print(
    f"Colunas / Columns: "
    f"{transformation_audit_columns}"
)

print(
    f"Ação / Action: "
    f"{transformation_action}"
)

print(
    f"Qualidade / Quality: "
    f"{quality_status}"
)

print(
    f"Reconciliação / Reconciliation: "
    f"{silver_reconciliation_status}"
)

print("=" * 70)
print("Status: SUCCESS")
print("=" * 70)

# Exibir registro completo em formato vertical
# Display the complete record in vertical format

df_transformation_audit.show(
    n=1,
    truncate=False,
    vertical=True
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 24. Persistência da auditoria de transformação
# 24. Transformation audit persistence
# ============================================================

from delta.tables import DeltaTable

# Inicializar variáveis de controle
# Initialize control variables

transformation_audit_completed = False

transformation_audit_action = None

# ------------------------------------------------------------
# Validar os controles anteriores
# Validate previous controls
# ------------------------------------------------------------

if not quality_gate_passed:

    raise ValueError(
        "Controle de qualidade não aprovado / "
        "Quality gate not approved"
    )

if not silver_reconciliation_passed:

    raise ValueError(
        "Reconciliação não aprovada / "
        "Reconciliation not approved"
    )

if transformation_audit_rows != 1:

    raise ValueError(
        "Quantidade inválida de registros de auditoria / "
        "Invalid audit record count"
    )

if transformation_audit_columns != 40:

    raise ValueError(
        "Estrutura de auditoria inválida / "
        "Invalid audit structure"
    )

# Validar o identificador da execução atual
# Validate the current execution identifier

current_audit_record = (
    df_transformation_audit.first()
)

if current_audit_record["transformation_id"] != transformation_id:

    raise ValueError(
        "Identificador de auditoria divergente / "
        "Audit identifier mismatch"
    )

if (
    current_audit_record["quality_status"] != "SUCCESS"
    or current_audit_record["reconciliation_status"] != "SUCCESS"
):

    raise ValueError(
        "Status de auditoria inválido / "
        "Invalid audit status"
    )

# ------------------------------------------------------------
# Verificar existência da tabela de auditoria
# Check audit table availability
# ------------------------------------------------------------

transformation_audit_table_exists = (
    spark.catalog.tableExists(audit_table)
)

# ------------------------------------------------------------
# Cenário 1 — Criar a tabela de auditoria
# Scenario 1 — Create the audit table
# ------------------------------------------------------------

if not transformation_audit_table_exists:

    print(
        "Criando tabela de auditoria / "
        "Creating audit table"
    )

    (
        df_transformation_audit.write

        .format("delta")

        .mode("errorifexists")

        .saveAsTable(audit_table)
    )

    transformation_audit_action = "TABLE_CREATED"

# ------------------------------------------------------------
# Cenário 2 — Atualizar o histórico de auditoria
# Scenario 2 — Update audit history
# ------------------------------------------------------------

else:

    # Ler a estrutura existente
    # Read the existing structure

    df_existing_transformation_audit = (
        spark.table(audit_table)
    )

    # Definir o esquema esperado
    # Define the expected schema

    expected_audit_schema = [

        (
            field.name,
            field.dataType.simpleString()
        )

        for field in df_transformation_audit.schema.fields
    ]

    # Recuperar o esquema existente
    # Retrieve the existing schema

    existing_audit_schema = [

        (
            field.name,
            field.dataType.simpleString()
        )

        for field
        in df_existing_transformation_audit.schema.fields
    ]

    # Validar a compatibilidade estrutural
    # Validate structural compatibility

    if expected_audit_schema != existing_audit_schema:

        raise ValueError(
            "Schema de auditoria incompatível / "
            "Incompatible audit schema"
        )

    # Verificar registros existentes da execução
    # Check existing execution records

    existing_execution_count = (

        df_existing_transformation_audit

        .filter(
            F.col("transformation_id")
            == transformation_id
        )

        .count()
    )

    if existing_execution_count > 1:

        raise ValueError(
            "Identificador duplicado na auditoria / "
            "Duplicate audit identifier"
        )

    # Recuperar a tabela Delta
    # Retrieve the Delta table

    delta_transformation_audit = (
        DeltaTable.forName(
            spark,
            audit_table
        )
    )

    # Inserir somente execuções ainda não registradas
    # Insert only previously unregistered executions

    (
        delta_transformation_audit

        .alias("target")

        .merge(
            df_transformation_audit.alias("source"),

            """
            target.transformation_id =
            source.transformation_id
            """
        )

        .whenNotMatchedInsertAll()

        .execute()
    )

    if existing_execution_count == 0:

        transformation_audit_action = "MERGE_COMPLETED"

    else:

        transformation_audit_action = "ALREADY_REGISTERED"

# ------------------------------------------------------------
# Atualizar o catálogo e reler a auditoria
# Refresh the catalog and reload the audit table
# ------------------------------------------------------------

spark.catalog.refreshTable(audit_table)

df_transformation_audit_persisted = (
    spark.table(audit_table)
)

# ------------------------------------------------------------
# Recuperar o registro da execução atual
# Retrieve the current execution record
# ------------------------------------------------------------

df_current_transformation_audit = (

    df_transformation_audit_persisted

    .filter(
        F.col("transformation_id")
        == transformation_id
    )
)

# ------------------------------------------------------------
# Calcular métricas de auditoria
# Calculate audit metrics
# ------------------------------------------------------------

transformation_audit_record_count = (
    df_current_transformation_audit.count()
)

total_transformation_audit_records = (
    df_transformation_audit_persisted.count()
)

persisted_audit_columns = len(
    df_transformation_audit_persisted.columns
)

# ------------------------------------------------------------
# Validar a unicidade da execução
# Validate execution uniqueness
# ------------------------------------------------------------

if transformation_audit_record_count != 1:

    raise ValueError(
        "Falha na unicidade da auditoria / "
        "Audit uniqueness validation failed"
    )

if persisted_audit_columns != transformation_audit_columns:

    raise ValueError(
        "Divergência de colunas da auditoria / "
        "Audit column count mismatch"
    )

# ------------------------------------------------------------
# Reconciliar o conteúdo do registro persistido
# Reconcile the persisted record content
# ------------------------------------------------------------

audit_comparison_columns = (
    df_transformation_audit.columns
)

# Preservar o timestamp original em reexecuções
# Preserve the original timestamp on retries

if transformation_audit_action == "ALREADY_REGISTERED":

    audit_comparison_columns = [

        column_name

        for column_name in audit_comparison_columns

        if column_name != "audit_timestamp"
    ]

df_expected_audit = (
    df_transformation_audit.select(
        *audit_comparison_columns
    )
)

df_actual_audit = (
    df_current_transformation_audit.select(
        *audit_comparison_columns
    )
)

audit_missing_records = (

    df_expected_audit

    .exceptAll(df_actual_audit)

    .count()
)

audit_unexpected_records = (

    df_actual_audit

    .exceptAll(df_expected_audit)

    .count()
)

if (
    audit_missing_records > 0
    or audit_unexpected_records > 0
):

    raise ValueError(
        "Falha na reconciliação da auditoria / "
        "Audit reconciliation failed"
    )

# Registrar conclusão da auditoria
# Record audit completion

transformation_audit_completed = True

# ------------------------------------------------------------
# Exibir resultados da persistência
# Display persistence results
# ------------------------------------------------------------

print("=" * 70)
print("Auditoria Silver / Silver audit")
print("=" * 70)

print(f"Tabela / Table: {audit_table}")

print("Formato / Format: DELTA")

print(
    f"Ação / Action: "
    f"{transformation_audit_action}"
)

print("-" * 70)

print(
    f"ID da transformação / Transformation ID: "
    f"{transformation_id}"
)

print(
    f"ID da ingestão / Ingestion ID: "
    f"{source_ingestion_id}"
)

print("-" * 70)

print(
    f"Registros da execução / Execution records: "
    f"{transformation_audit_record_count}"
)

print(
    f"Registros históricos / Historical records: "
    f"{total_transformation_audit_records}"
)

print(
    f"Colunas persistidas / Persisted columns: "
    f"{persisted_audit_columns}"
)

print(
    f"Colunas comparadas / Compared columns: "
    f"{len(audit_comparison_columns)}"
)

print("-" * 70)

print(
    f"Registros ausentes / Missing records: "
    f"{audit_missing_records}"
)

print(
    f"Registros adicionais / Unexpected records: "
    f"{audit_unexpected_records}"
)

print(
    f"Auditoria concluída / Audit completed: "
    f"{transformation_audit_completed}"
)

print("=" * 70)
print("Status: SUCCESS")
print("=" * 70)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ---
# 
# ## PT-BR | Resultados da transformação Silver
# 
# A transformação dos dados do dataset IBM Telco Customer Churn foi
# concluída com sucesso na camada Silver do Lakehouse, utilizando
# Microsoft Fabric, PySpark e Delta Lake.
# 
# O processamento contemplou padronização, limpeza, tipagem,
# tratamento de valores ausentes, aplicação de regras de negócio,
# controles de qualidade, rastreabilidade, persistência,
# reconciliação e auditoria.
# 
# ### Resultados da carga inicial
# 
# | Indicador | Resultado |
# |---|---:|
# | Registros de origem | 7.043 |
# | Registros transformados | 7.043 |
# | Registros persistidos | 7.043 |
# | Clientes distintos | 7.043 |
# | Colunas de origem | 26 |
# | Colunas de negócio | 21 |
# | Colunas técnicas | 10 |
# | Total de colunas Silver | 31 |
# | Valores ausentes tratados | 11 |
# | Valores ausentes após tratamento em total_charges | 0 |
# | Identificadores inválidos | 0 |
# | Identificadores duplicados | 0 |
# | Erros de conversão | 0 |
# | Valores categóricos inválidos | 0 |
# | Registros perdidos | 0 |
# | Registros adicionais | 0 |
# 
# ### Regras de negócio implementadas
# 
# | Código | Regra de negócio | Resultado |
# |---|---|---|
# | BR-001 | Tratamento de valores ausentes em TotalCharges | SUCCESS |
# | BR-002 | Integridade da chave de negócio | SUCCESS |
# | BR-003 | Consistência dos valores monetários | SUCCESS |
# | BR-004 | Validação do tempo de permanência | SUCCESS |
# | BR-005 | Validação da variável alvo Churn | SUCCESS |
# | BR-006 | Validação dos domínios categóricos | SUCCESS |
# | BR-007 | Consistência dos serviços de internet | SUCCESS |
# | BR-008 | Consistência dos serviços de telefonia | SUCCESS |
# 
# ### Controle de qualidade
# 
# | Indicador | Resultado |
# |---|---:|
# | Regras avaliadas | 8 |
# | Regras aprovadas | 8 |
# | Regras reprovadas | 0 |
# | Percentual de aprovação | 100% |
# | Quality Gate | SUCCESS |
# 
# Todas as regras de qualidade implementadas foram aprovadas
# na execução de referência.
# 
# ### Transformações realizadas
# 
# - Padronização dos nomes das colunas para snake_case.
# - Remoção de espaços em branco nas extremidades dos textos.
# - Conversão de valores vazios em nulos.
# - Conversão explícita dos tipos de dados.
# - Aplicação de precisão decimal aos valores monetários.
# - Tratamento condicional dos valores ausentes em total_charges.
# - Preservação das categorias originais de negócio.
# - Validação da unicidade dos clientes.
# - Validação cruzada dos serviços contratados.
# - Inclusão de metadados de transformação.
# 
# ### Tratamento de valores ausentes
# 
# Foram identificados 11 registros com valores ausentes em
# `total_charges`, equivalentes a aproximadamente 0,1562% da base.
# 
# A investigação demonstrou que todos esses registros apresentavam
# `tenure` igual a zero.
# 
# Com base na hipótese de clientes que ainda não completaram
# o primeiro ciclo de faturamento, foi aplicada a regra BR-001,
# atribuindo o valor 0,00 exclusivamente aos registros elegíveis.
# 
# A hipótese foi adotada para fins analíticos e permanece sujeita
# à confirmação por informações adicionais de faturamento.
# 
# A coluna `_total_charges_imputed` foi criada para garantir
# a rastreabilidade das imputações realizadas.
# 
# Nenhum cliente foi excluído durante esse tratamento.
# 
# ### Distribuição da variável alvo
# 
# | Classificação | Clientes | Percentual |
# |---|---:|---:|
# | Sem cancelamento | 5.174 | 73,463% |
# | Com cancelamento | 1.869 | 26,537% |
# | Total | 7.043 | 100% |
# 
# Foi identificado desbalanceamento entre as classes da variável
# alvo, aspecto que será considerado nas etapas posteriores
# de preparação e avaliação dos modelos preditivos.
# 
# ### Metadados e rastreabilidade
# 
# | Coluna | Finalidade |
# |---|---|
# | `_ingestion_id` | Identificador da ingestão original |
# | `_ingestion_timestamp` | Data e hora da ingestão |
# | `_source_file` | Arquivo de origem |
# | `_source_path` | Caminho de origem |
# | `_load_type` | Tipo de carga |
# | `_total_charges_imputed` | Indicador de imputação |
# | `_transformation_id` | Identificador da transformação |
# | `_transformation_timestamp` | Data e hora da transformação |
# | `_transformation_version` | Versão das transformações |
# | `_source_table` | Tabela de origem |
# 
# ### Persistência e auditoria
# 
# | Propriedade | Configuração |
# |---|---|
# | Plataforma | Microsoft Fabric |
# | Lakehouse | `lh_customer_churn` |
# | Origem | `bronze.customers` |
# | Destino | `silver.customers` |
# | Auditoria | `audit.transformation_log` |
# | Formato | Delta Lake |
# | Processamento | FULL |
# | Versão | 1.0.0 |
# | Granularidade | Um registro por cliente |
# | Colunas da auditoria | 40 |
# 
# ### Controle de reprocessamento e idempotência
# 
# O processamento incorpora mecanismos de identificação de dados
# previamente processados, comparação bidirecional de registros,
# validação de schema e prevenção de gravações redundantes.
# 
# As seguintes ações foram implementadas.
# 
# | Ação | Comportamento |
# |---|---|
# | CREATE | Criação inicial da tabela |
# | SKIP | Preservação dos dados existentes |
# | UPDATE_REQUIRED | Interrupção para análise de alterações |
# | SCHEMA_MISMATCH | Interrupção por incompatibilidade estrutural |
# 
# Os metadados dinâmicos `_transformation_id` e
# `_transformation_timestamp` são excluídos da comparação de
# conteúdo durante o reprocessamento.
# 
# A versão da transformação e os metadados de origem permanecem
# incluídos na comparação.
# 
# ### Evidência do teste de idempotência
# 
# | Indicador | Primeira execução | Segunda execução |
# |---|---:|---:|
# | Ação | CREATE | SKIP |
# | Status da gravação | CREATED | SKIPPED |
# | Registros recebidos | 7.043 | 7.043 |
# | Registros gravados | 7.043 | 0 |
# | Registros persistidos | 7.043 | 7.043 |
# | Colunas persistidas | 31 | 31 |
# | Colunas comparadas | 31 | 29 |
# | Registros históricos de auditoria | 1 | 2 |
# | Reconciliação | SUCCESS | SUCCESS |
# 
# O teste confirmou a idempotência no cenário de duas execuções
# sequenciais com os mesmos dados de origem e a mesma versão
# das regras de transformação.
# 
# O histórico de auditoria foi atualizado, preservando os dados
# existentes na camada Silver.
# 
# ### Conclusão
# 
# A camada Silver foi implementada e validada com sucesso,
# preservando a granularidade dos dados, a integridade dos
# registros e a rastreabilidade entre as camadas.
# 
# A tabela `silver.customers` está disponível para análise
# exploratória, construção da camada Gold, engenharia de atributos
# e desenvolvimento de modelos preditivos de churn.
# 
# ---
# 
# ## EN | Silver Transformation Results
# 
# The IBM Telco Customer Churn dataset was successfully transformed
# in the Silver layer of the Lakehouse using Microsoft Fabric,
# PySpark and Delta Lake.
# 
# The processing workflow included standardization, cleansing,
# data type conversion, missing value treatment, business rule
# validation, quality controls, traceability, persistence,
# reconciliation and auditing.
# 
# ### Initial Load Results
# 
# | Indicator | Result |
# |---|---:|
# | Source records | 7,043 |
# | Transformed records | 7,043 |
# | Persisted records | 7,043 |
# | Distinct customers | 7,043 |
# | Source columns | 26 |
# | Business columns | 21 |
# | Technical columns | 10 |
# | Total Silver columns | 31 |
# | Missing values treated | 11 |
# | Remaining missing values in total_charges | 0 |
# | Invalid customer identifiers | 0 |
# | Duplicate customer identifiers | 0 |
# | Conversion errors | 0 |
# | Invalid categorical values | 0 |
# | Missing records | 0 |
# | Unexpected records | 0 |
# 
# ### Implemented Business Rules
# 
# | Code | Business rule | Result |
# |---|---|---|
# | BR-001 | Missing value treatment in TotalCharges | SUCCESS |
# | BR-002 | Business key integrity | SUCCESS |
# | BR-003 | Monetary value consistency | SUCCESS |
# | BR-004 | Customer tenure validation | SUCCESS |
# | BR-005 | Churn target variable validation | SUCCESS |
# | BR-006 | Categorical domain validation | SUCCESS |
# | BR-007 | Internet service consistency | SUCCESS |
# | BR-008 | Phone service consistency | SUCCESS |
# 
# ### Data Quality Gate
# 
# | Indicator | Result |
# |---|---:|
# | Evaluated rules | 8 |
# | Passed rules | 8 |
# | Failed rules | 0 |
# | Pass rate | 100% |
# | Quality Gate | SUCCESS |
# 
# All implemented data quality rules passed during the
# reference execution.
# 
# ### Applied Transformations
# 
# - Standardization of column names using snake_case.
# - Removal of leading and trailing whitespace.
# - Conversion of empty values to null.
# - Explicit data type conversion.
# - Application of decimal precision to monetary values.
# - Conditional imputation of missing total_charges values.
# - Preservation of original business categories.
# - Customer uniqueness validation.
# - Cross-field validation of subscribed services.
# - Addition of transformation metadata.
# 
# ### Missing Value Treatment
# 
# A total of 11 records contained missing values in
# `total_charges`, representing approximately 0.1562%
# of the dataset.
# 
# The investigation confirmed that all affected records
# had a `tenure` value of zero.
# 
# Based on the hypothesis that these customers had not yet
# completed their first billing cycle, business rule BR-001
# assigned a value of 0.00 exclusively to eligible records.
# 
# This hypothesis was adopted for analytical purposes
# and remains subject to confirmation through additional
# billing information.
# 
# The `_total_charges_imputed` column was created to ensure
# traceability of the imputed values.
# 
# No customer records were removed during this treatment.
# 
# ### Target Variable Distribution
# 
# | Classification | Customers | Percentage |
# |---|---:|---:|
# | No churn | 5,174 | 73.463% |
# | Churn | 1,869 | 26.537% |
# | Total | 7,043 | 100% |
# 
# A class imbalance was identified in the target variable.
# This characteristic will be considered during subsequent
# data preparation and predictive model evaluation.
# 
# ### Metadata and Traceability
# 
# | Column | Purpose |
# |---|---|
# | `_ingestion_id` | Original ingestion identifier |
# | `_ingestion_timestamp` | Ingestion timestamp |
# | `_source_file` | Source file |
# | `_source_path` | Source path |
# | `_load_type` | Load type |
# | `_total_charges_imputed` | Imputation indicator |
# | `_transformation_id` | Transformation identifier |
# | `_transformation_timestamp` | Transformation timestamp |
# | `_transformation_version` | Transformation version |
# | `_source_table` | Source table |
# 
# ### Persistence and Auditing
# 
# | Property | Configuration |
# |---|---|
# | Platform | Microsoft Fabric |
# | Lakehouse | `lh_customer_churn` |
# | Source | `bronze.customers` |
# | Target | `silver.customers` |
# | Audit | `audit.transformation_log` |
# | Format | Delta Lake |
# | Processing | FULL |
# | Version | 1.0.0 |
# | Granularity | One record per customer |
# | Audit columns | 40 |
# 
# ### Reprocessing Control and Idempotency
# 
# The processing workflow includes mechanisms to identify
# previously processed data, perform bidirectional record
# comparisons, validate schemas and prevent redundant writes.
# 
# The following processing actions were implemented.
# 
# | Action | Behavior |
# |---|---|
# | CREATE | Initial table creation |
# | SKIP | Preserve existing data |
# | UPDATE_REQUIRED | Stop processing for change review |
# | SCHEMA_MISMATCH | Stop processing due to schema incompatibility |
# 
# The dynamic metadata columns `_transformation_id` and
# `_transformation_timestamp` are excluded from content
# comparisons during reprocessing.
# 
# Transformation version and source metadata remain
# included in the comparison.
# 
# ### Idempotency Test Evidence
# 
# | Indicator | First execution | Second execution |
# |---|---:|---:|
# | Action | CREATE | SKIP |
# | Write status | CREATED | SKIPPED |
# | Incoming records | 7,043 | 7,043 |
# | Written records | 7,043 | 0 |
# | Persisted records | 7,043 | 7,043 |
# | Persisted columns | 31 | 31 |
# | Compared columns | 31 | 29 |
# | Historical audit records | 1 | 2 |
# | Reconciliation | SUCCESS | SUCCESS |
# 
# The test confirmed idempotency across two sequential
# executions using the same source data and transformation
# rules version.
# 
# The audit history was updated while preserving the existing
# Silver layer data.
# 
# ### Conclusion
# 
# The Silver layer was successfully implemented and validated,
# preserving data granularity, record integrity and
# cross-layer traceability.
# 
# The `silver.customers` table is available for exploratory
# data analysis, Gold layer development, feature engineering
# and predictive churn modeling.
# 
# ---

