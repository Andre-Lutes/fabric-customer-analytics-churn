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

# # 03 — Exploratory Data Analysis (EDA)
# 
# ## Customer Analytics & Churn Prediction
# 
# **Project:** Telecom Customer Analytics & Churn Prediction  
# **Platform:** Microsoft Fabric  
# **Lakehouse:** lh_customer_churn  
# **Source table:** silver.customers  
# **Dataset:** IBM Telco Customer Churn  
# **Author:** André Lutes Galvão  
# **Version:** 1.0.0  
# **Status:** In development
# 
# ---
# 
# # PT-BR | Análise Exploratória de Dados
# 
# ## 1. Objetivo
# 
# Realizar uma análise exploratória dos dados de clientes do setor de
# telecomunicações, utilizando os dados tratados e validados na camada
# Silver do Lakehouse.
# 
# O objetivo é identificar padrões de comportamento, características
# dos clientes e fatores associados ao cancelamento de serviços (churn),
# produzindo informações que apoiem decisões de retenção e as próximas
# etapas de modelagem preditiva.
# 
# ## 2. Contexto de negócio
# 
# O cancelamento de clientes representa um desafio importante para
# empresas de telecomunicações, com impacto sobre a receita recorrente,
# os custos de aquisição e a sustentabilidade do negócio.
# 
# A compreensão das características associadas ao churn permite
# identificar segmentos que merecem investigação e apoiar o
# desenvolvimento de estratégias de retenção.
# 
# ## 3. Fonte dos dados
# 
# | Propriedade | Descrição |
# |---|---|
# | Lakehouse | lh_customer_churn |
# | Camada | Silver |
# | Tabela | silver.customers |
# | Formato | Delta Lake |
# | Registros esperados | 7.043 |
# | Colunas de negócio | 21 |
# | Colunas técnicas | 10 |
# | Total de colunas | 31 |
# | Chave de negócio | customer_id |
# | Variável alvo | churn |
# | Granularidade | Um registro por cliente |
# 
# ## 4. Perguntas de negócio
# 
# - Qual é a taxa geral de churn?
# - Como o tempo de permanência está associado ao cancelamento?
# - Quais tipos de contrato apresentam maiores taxas de churn?
# - Existe associação entre o valor da mensalidade e o cancelamento?
# - Como os métodos de pagamento se relacionam com o churn?
# - Quais serviços apresentam maiores diferenças nas taxas de retenção?
# - Existem diferenças de churn entre segmentos demográficos?
# - Quais características apresentam potencial para a modelagem preditiva?
# 
# ## 5. Escopo da análise
# 
# - Validação da fonte de dados.
# - Seleção das variáveis de negócio.
# - Estatística descritiva.
# - Análise da distribuição da variável alvo.
# - Análise univariada.
# - Análise bivariada.
# - Análise multivariada.
# - Análise de correlações.
# - Investigação de valores extremos.
# - Visualização de dados.
# - Identificação de padrões de comportamento.
# - Formulação de hipóteses de negócio.
# - Consolidação dos principais resultados.
# 
# ## 6. Tecnologias
# 
# | Tecnologia | Finalidade |
# |---|---|
# | Microsoft Fabric | Plataforma de dados |
# | OneLake | Armazenamento |
# | Delta Lake | Persistência dos dados de origem |
# | PySpark | Leitura e processamento |
# | Pandas | Manipulação e análise |
# | NumPy | Operações numéricas |
# | Matplotlib | Visualização de dados |
# | Seaborn | Visualização estatística |
# | SciPy | Análises estatísticas |
# 
# ## 7. Diretrizes metodológicas
# 
# - Preservar a integridade da tabela Silver.
# - Não realizar alterações nos dados persistidos na origem.
# - Separar variáveis de negócio e metadados técnicos.
# - Validar os resultados das transformações analíticas.
# - Considerar o tratamento de valores ausentes realizado anteriormente.
# - Avaliar o desbalanceamento da variável alvo.
# - Evitar interpretações causais baseadas apenas em correlações.
# - Documentar as interpretações e limitações da análise.
# - Preservar a reprodutibilidade dos resultados.
# - Prevenir vazamento de dados nas etapas de modelagem preditiva.
# 
# ## 8. Resultados esperados
# 
# - Compreensão do perfil dos clientes.
# - Identificação de segmentos com maiores taxas observadas de churn.
# - Identificação de associações entre variáveis.
# - Geração de hipóteses para estratégias de retenção.
# - Apoio à construção da camada Gold.
# - Subsídios para engenharia de atributos e modelagem preditiva.
# 
# ---
# 
# # EN | Exploratory Data Analysis
# 
# ## 1. Objective
# 
# Perform exploratory data analysis on telecommunications customer
# data using the cleansed and validated Silver layer of the Lakehouse.
# 
# The objective is to identify behavioral patterns, customer
# characteristics and factors associated with customer churn,
# providing insights to support retention decisions and subsequent
# predictive modeling activities.
# 
# ## 2. Business context
# 
# Customer churn represents a significant challenge for
# telecommunications companies, affecting recurring revenue,
# customer acquisition costs and business sustainability.
# 
# Understanding the characteristics associated with churn helps
# identify customer segments that require further investigation
# and supports the development of retention strategies.
# 
# ## 3. Data source
# 
# | Property | Description |
# |---|---|
# | Lakehouse | lh_customer_churn |
# | Layer | Silver |
# | Table | silver.customers |
# | Format | Delta Lake |
# | Expected records | 7,043 |
# | Business columns | 21 |
# | Technical columns | 10 |
# | Total columns | 31 |
# | Business key | customer_id |
# | Target variable | churn |
# | Granularity | One record per customer |
# 
# ## 4. Business questions
# 
# - What is the overall churn rate?
# - How is customer tenure associated with churn?
# - Which contract types have the highest churn rates?
# - Is there an association between monthly charges and churn?
# - How are payment methods related to churn?
# - Which services show the largest differences in retention rates?
# - Are there differences in churn across demographic segments?
# - Which characteristics may support predictive modeling?
# 
# ## 5. Analysis scope
# 
# - Data source validation.
# - Business variable selection.
# - Descriptive statistics.
# - Target variable distribution analysis.
# - Univariate analysis.
# - Bivariate analysis.
# - Multivariate analysis.
# - Correlation analysis.
# - Outlier investigation.
# - Data visualization.
# - Behavioral pattern identification.
# - Business hypothesis formulation.
# - Consolidation of key findings.
# 
# ## 6. Technologies
# 
# | Technology | Purpose |
# |---|---|
# | Microsoft Fabric | Data platform |
# | OneLake | Data storage |
# | Delta Lake | Source data persistence |
# | PySpark | Data reading and processing |
# | Pandas | Data manipulation and analysis |
# | NumPy | Numerical operations |
# | Matplotlib | Data visualization |
# | Seaborn | Statistical visualization |
# | SciPy | Statistical analysis |
# 
# ## 7. Methodological guidelines
# 
# - Preserve the integrity of the Silver table.
# - Avoid modifying persisted source data.
# - Separate business variables from technical metadata.
# - Validate analytical transformation results.
# - Consider the missing value treatment previously applied.
# - Assess target variable class imbalance.
# - Avoid causal interpretations based solely on correlations.
# - Document analytical interpretations and limitations.
# - Preserve result reproducibility.
# - Prevent data leakage during predictive modeling.
# 
# ## 8. Expected outcomes
# 
# - Understanding customer profiles.
# - Identification of segments with higher observed churn rates.
# - Identification of associations between variables.
# - Development of hypotheses for retention strategies.
# - Support for Gold layer development.
# - Insights for feature engineering and predictive modeling.
# 
# ---


# CELL ********************

# ============================================================
# 02. Configuração do ambiente analítico
# 02. Analytical environment setup
# ============================================================

# ------------------------------------------------------------
# 1. Bibliotecas padrão do Python
# 1. Python standard libraries
# ------------------------------------------------------------

import platform

# ------------------------------------------------------------
# 2. Processamento distribuído
# 2. Distributed processing
# ------------------------------------------------------------

import pyspark

from pyspark.sql import functions as F
from pyspark.sql import types as T

# ------------------------------------------------------------
# 3. Manipulação e análise de dados
# 3. Data manipulation and analysis
# ------------------------------------------------------------

import pandas as pd
import numpy as np

# ------------------------------------------------------------
# 4. Visualização de dados
# 4. Data visualization
# ------------------------------------------------------------

import matplotlib
import matplotlib.pyplot as plt
import seaborn as sns

from matplotlib.ticker import PercentFormatter

# ------------------------------------------------------------
# 5. Análise estatística
# 5. Statistical analysis
# ------------------------------------------------------------

import scipy

from scipy import stats

# ------------------------------------------------------------
# 6. Configurações de exibição do Pandas
# 6. Pandas display settings
# ------------------------------------------------------------

# Definir a quantidade máxima de colunas exibidas
# Set the maximum number of displayed columns

pd.set_option("display.max_columns", 50)

# Definir a quantidade máxima de linhas exibidas
# Set the maximum number of displayed rows

pd.set_option("display.max_rows", 100)

# Definir a largura máxima de exibição
# Set the maximum display width

pd.set_option("display.width", 150)

# Configurar a exibição de números decimais
# Configure floating-point number formatting

pd.set_option("display.float_format", "{:,.4f}".format)

# ------------------------------------------------------------
# 7. Configurações de visualização
# 7. Visualization settings
# ------------------------------------------------------------

# Definir o estilo visual dos gráficos
# Set the chart visual style

sns.set_theme(
    style="whitegrid",
    context="notebook",
    font_scale=1.0
)

# Definir configurações padrão dos gráficos
# Define default chart settings

plt.rcParams.update({
    "figure.figsize": (12, 6),
    "figure.dpi": 120,
    "savefig.dpi": 300,
    "axes.titlesize": 14,
    "axes.labelsize": 11,
    "axes.titleweight": "bold",
    "axes.spines.top": False,
    "axes.spines.right": False,
    "xtick.labelsize": 10,
    "ytick.labelsize": 10,
    "legend.fontsize": 10,
    "figure.facecolor": "white",
    "axes.facecolor": "white"
})

# ------------------------------------------------------------
# 8. Identidade visual do projeto
# 8. Project visual identity
# ------------------------------------------------------------

# Definir paleta de cores consistente
# Define a consistent color palette

project_colors = {
    "primary": "#1F4E79",
    "secondary": "#2A9D8F",
    "accent": "#E9C46A",
    "negative": "#D1495B",
    "neutral": "#6C757D",
    "background": "#FFFFFF"
}

# Definir cores da variável alvo
# Define target variable colors

churn_palette = {
    "No": project_colors["primary"],
    "Yes": project_colors["negative"]
}

# ------------------------------------------------------------
# 9. Parâmetros de reprodutibilidade
# 9. Reproducibility parameters
# ------------------------------------------------------------

# Definir semente para operações aleatórias
# Set seed for random operations

random_seed = 42

np.random.seed(random_seed)

# ------------------------------------------------------------
# 10. Identificação das versões
# 10. Library version identification
# ------------------------------------------------------------

environment_versions = {
    "Python": platform.python_version(),
    "Apache Spark": spark.version,
    "PySpark": pyspark.__version__,
    "Pandas": pd.__version__,
    "NumPy": np.__version__,
    "Matplotlib": matplotlib.__version__,
    "Seaborn": sns.__version__,
    "SciPy": scipy.__version__
}

# ------------------------------------------------------------
# 11. Validação do ambiente
# 11. Environment validation
# ------------------------------------------------------------

# Validar a disponibilidade da sessão Spark
# Validate Spark session availability

if spark.range(1).count() != 1:
    raise RuntimeError(
        "Falha na validação da sessão Spark / "
        "Spark session validation failed"
    )

# Validar as versões identificadas
# Validate identified versions

if not all(environment_versions.values()):
    raise RuntimeError(
        "Falha na identificação das versões / "
        "Library version identification failed"
    )

# Registrar a conclusão da configuração
# Record environment setup completion

environment_setup_completed = True

# ------------------------------------------------------------
# 12. Relatório de execução
# 12. Execution report
# ------------------------------------------------------------

print("=" * 65)
print("Configuração do ambiente / Environment setup")
print("=" * 65)

print("Versões das bibliotecas / Library versions")
print("-" * 65)

for library, version in environment_versions.items():
    print(f"{library:<25} {version}")

print("-" * 65)

print(
    f"Versões identificadas / Identified versions: "
    f"{len(environment_versions)}"
)

print(
    f"Semente aleatória / Random seed: "
    f"{random_seed}"
)

print(
    f"Cores do projeto / Project colors: "
    f"{len(project_colors)}"
)

print(
    f"Paleta de churn / Churn palette: "
    f"{list(churn_palette.keys())}"
)

print(
    f"Ambiente configurado / Environment configured: "
    f"{environment_setup_completed}"
)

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
# 03. Parametrização da análise exploratória
# 03. Exploratory data analysis parameters
# ============================================================

# ------------------------------------------------------------
# 1. Validar a configuração do ambiente
# 1. Validate environment setup
# ------------------------------------------------------------

if not globals().get("environment_setup_completed", False):
    raise RuntimeError(
        "Ambiente não configurado / Environment not configured"
    )

# ------------------------------------------------------------
# 2. Identificação do projeto
# 2. Project identification
# ------------------------------------------------------------

project_name = "Customer Analytics & Churn Prediction"

dataset_name = "telco_customer_churn"

notebook_name = "03_exploratory_data_analysis"

analysis_version = "1.0.0"

# ------------------------------------------------------------
# 3. Configuração da fonte de dados
# 3. Data source configuration
# ------------------------------------------------------------

lakehouse_name = "lh_customer_churn"

source_schema = "silver"

source_table_name = "customers"

source_table = f"{source_schema}.{source_table_name}"

# ------------------------------------------------------------
# 4. Estrutura esperada da camada Silver
# 4. Expected Silver layer structure
# ------------------------------------------------------------

expected_rows = 7043

expected_business_columns = 21

expected_technical_columns = 10

expected_total_columns = (
    expected_business_columns
    + expected_technical_columns
)

# ------------------------------------------------------------
# 5. Identificação das variáveis principais
# 5. Main variable identification
# ------------------------------------------------------------

business_key = "customer_id"

target_column = "churn"

negative_class = "No"

positive_class = "Yes"

target_classes = [
    negative_class,
    positive_class
]

# ------------------------------------------------------------
# 6. Variáveis numéricas
# 6. Numerical variables
# ------------------------------------------------------------

numerical_columns = [
    "tenure",
    "monthly_charges",
    "total_charges"
]

# ------------------------------------------------------------
# 7. Variáveis categóricas binárias
# 7. Binary categorical variables
# ------------------------------------------------------------

binary_columns = [
    "gender",
    "senior_citizen",
    "partner",
    "dependents",
    "phone_service",
    "paperless_billing"
]

# ------------------------------------------------------------
# 8. Variáveis categóricas de múltiplas classes
# 8. Multiclass categorical variables
# ------------------------------------------------------------

multiclass_columns = [
    "multiple_lines",
    "internet_service",
    "online_security",
    "online_backup",
    "device_protection",
    "tech_support",
    "streaming_tv",
    "streaming_movies",
    "contract",
    "payment_method"
]

# ------------------------------------------------------------
# 9. Consolidação das variáveis categóricas
# 9. Consolidation of categorical variables
# ------------------------------------------------------------

categorical_columns = (
    binary_columns
    + multiclass_columns
)

# ------------------------------------------------------------
# 10. Variáveis explicativas
# 10. Explanatory variables
# ------------------------------------------------------------

explanatory_columns = (
    numerical_columns
    + categorical_columns
)

# ------------------------------------------------------------
# 11. Consolidação das colunas de negócio
# 11. Consolidation of business columns
# ------------------------------------------------------------

business_columns = (
    [business_key]
    + explanatory_columns
    + [target_column]
)

# ------------------------------------------------------------
# 12. Metadados relevantes para auditoria analítica
# 12. Relevant metadata for analytical auditing
# ------------------------------------------------------------

imputation_flag = "_total_charges_imputed"

ingestion_id_column = "_ingestion_id"

transformation_id_column = "_transformation_id"

transformation_version_column = "_transformation_version"

analytical_metadata = [
    imputation_flag,
    ingestion_id_column,
    transformation_id_column,
    transformation_version_column
]

# ------------------------------------------------------------
# 13. Parâmetros estatísticos
# 13. Statistical parameters
# ------------------------------------------------------------

# Nível de significância
# Significance level

significance_level = 0.05

# Nível de confiança
# Confidence level

confidence_level = 1 - significance_level

# Multiplicador para investigação de valores extremos
# Multiplier for outlier investigation

iqr_multiplier = 1.5

# Casas decimais para apresentação dos resultados
# Decimal places for result presentation

decimal_places = 4

# Quantidade de registros para visualização
# Number of records for preview

preview_rows = 5

# ------------------------------------------------------------
# 14. Valores de referência da camada Silver
# 14. Silver layer reference values
# ------------------------------------------------------------

expected_imputed_records = 11

expected_churn_yes = 1869

expected_churn_no = 5174

# ------------------------------------------------------------
# 15. Validação dos parâmetros
# 15. Parameter validation
# ------------------------------------------------------------

# Validar a quantidade de colunas de negócio
# Validate business column count

if len(business_columns) != expected_business_columns:
    raise ValueError(
        "Quantidade incorreta de colunas de negócio / "
        "Incorrect business column count"
    )

# Validar duplicidade de nomes
# Validate duplicate column names

if len(business_columns) != len(set(business_columns)):
    raise ValueError(
        "Colunas de negócio duplicadas / "
        "Duplicate business columns"
    )

# Validar separação entre variáveis numéricas e categóricas
# Validate numerical and categorical variable separation

if set(numerical_columns) & set(categorical_columns):
    raise ValueError(
        "Sobreposição de variáveis / Variable overlap"
    )

# Validar a exclusão do identificador das variáveis explicativas
# Validate identifier exclusion from explanatory variables

if business_key in explanatory_columns:
    raise ValueError(
        "Identificador incluído nas variáveis explicativas / "
        "Identifier included in explanatory variables"
    )

# Validar a exclusão da variável alvo
# Validate target variable exclusion

if target_column in explanatory_columns:
    raise ValueError(
        "Variável alvo incluída nas variáveis explicativas / "
        "Target included in explanatory variables"
    )

# Validar a separação dos metadados técnicos
# Validate technical metadata separation

if set(business_columns) & set(analytical_metadata):
    raise ValueError(
        "Metadados presentes nas colunas de negócio / "
        "Metadata found in business columns"
    )

# Validar o nível de significância
# Validate significance level

if not 0 < significance_level < 1:
    raise ValueError(
        "Nível de significância inválido / "
        "Invalid significance level"
    )

# Validar a distribuição de referência
# Validate reference distribution

if expected_churn_yes + expected_churn_no != expected_rows:
    raise ValueError(
        "Distribuição de referência inconsistente / "
        "Inconsistent reference distribution"
    )

# Validar a compatibilidade da paleta de cores
# Validate color palette compatibility

if set(target_classes) != set(churn_palette.keys()):
    raise ValueError(
        "Paleta de churn incompatível / "
        "Incompatible churn palette"
    )

# Registrar a conclusão da parametrização
# Record parameter setup completion

analysis_parameters_validated = True

# ------------------------------------------------------------
# 16. Relatório de execução
# 16. Execution report
# ------------------------------------------------------------

print("=" * 70)
print("Parâmetros da análise / Analysis parameters")
print("=" * 70)

print(f"Projeto / Project: {project_name}")
print(f"Dataset: {dataset_name}")
print(f"Notebook: {notebook_name}")
print(f"Versão / Version: {analysis_version}")

print("-" * 70)

print(f"Lakehouse: {lakehouse_name}")
print(f"Tabela de origem / Source table: {source_table}")
print(f"Registros esperados / Expected rows: {expected_rows}")
print(f"Colunas esperadas / Expected columns: {expected_total_columns}")

print("-" * 70)
print("Classificação das variáveis / Variable classification")
print("-" * 70)

print(f"Chave de negócio / Business key: {business_key}")
print(f"Variável alvo / Target variable: {target_column}")
print(f"Classe positiva / Positive class: {positive_class}")

print(f"Numéricas / Numerical: {len(numerical_columns)}")
print(f"Binárias / Binary: {len(binary_columns)}")
print(f"Multiclasses / Multiclass: {len(multiclass_columns)}")
print(f"Categóricas / Categorical: {len(categorical_columns)}")
print(f"Explicativas / Explanatory: {len(explanatory_columns)}")
print(f"Colunas de negócio / Business columns: {len(business_columns)}")
print(f"Colunas técnicas esperadas / Expected technical columns: "
      f"{expected_technical_columns}")

print("-" * 70)
print("Parâmetros estatísticos / Statistical parameters")
print("-" * 70)

print(f"Significância / Significance: {significance_level:.0%}")
print(f"Confiança / Confidence: {confidence_level:.0%}")
print(f"Multiplicador IQR / IQR multiplier: {iqr_multiplier}")
print(f"Casas decimais / Decimal places: {decimal_places}")
print(f"Semente aleatória / Random seed: {random_seed}")

print("-" * 70)
print(f"Parâmetros validados / Parameters validated: "
      f"{analysis_parameters_validated}")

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
# 04. Leitura e validação da camada Silver
# 04. Silver layer loading and validation
# ============================================================

# ------------------------------------------------------------
# 1. Validar os pré-requisitos
# 1. Validate prerequisites
# ------------------------------------------------------------

silver_source_validated = False

if not globals().get("analysis_parameters_validated", False):
    raise RuntimeError(
        "Parâmetros não configurados / "
        "Analysis parameters not configured"
    )

# ------------------------------------------------------------
# 2. Verificar a existência da tabela
# 2. Check table existence
# ------------------------------------------------------------

source_table_exists = spark.catalog.tableExists(source_table)

if not source_table_exists:
    raise ValueError(
        f"Tabela não encontrada / Table not found: {source_table}"
    )

# ------------------------------------------------------------
# 3. Carregar os dados da camada Silver
# 3. Load Silver layer data
# ------------------------------------------------------------

df_silver = spark.table(source_table)

# ------------------------------------------------------------
# 4. Identificar a estrutura da tabela
# 4. Identify table structure
# ------------------------------------------------------------

source_columns = df_silver.columns

actual_total_columns = len(source_columns)

technical_columns = [
    column_name
    for column_name in source_columns
    if column_name.startswith("_")
]

actual_technical_columns = len(technical_columns)

missing_business_columns = sorted(
    set(business_columns) - set(source_columns)
)

missing_metadata_columns = sorted(
    set(analytical_metadata) - set(source_columns)
)

unexpected_business_columns = sorted(
    set(source_columns)
    - set(technical_columns)
    - set(business_columns)
)

duplicate_columns = sorted({
    column_name
    for column_name in source_columns
    if source_columns.count(column_name) > 1
})

# ------------------------------------------------------------
# 5. Validar a estrutura
# 5. Validate structure
# ------------------------------------------------------------

if missing_business_columns:
    raise ValueError(
        f"Colunas de negócio ausentes / Missing business columns: "
        f"{missing_business_columns}"
    )

if missing_metadata_columns:
    raise ValueError(
        f"Metadados ausentes / Missing metadata: "
        f"{missing_metadata_columns}"
    )

if unexpected_business_columns:
    raise ValueError(
        f"Colunas de negócio inesperadas / "
        f"Unexpected business columns: "
        f"{unexpected_business_columns}"
    )

if duplicate_columns:
    raise ValueError(
        f"Colunas duplicadas / Duplicate columns: "
        f"{duplicate_columns}"
    )

if actual_total_columns != expected_total_columns:
    raise ValueError(
        "Quantidade de colunas divergente / Column count mismatch"
    )

if actual_technical_columns != expected_technical_columns:
    raise ValueError(
        "Quantidade de colunas técnicas divergente / "
        "Technical column count mismatch"
    )

# ------------------------------------------------------------
# 6. Validar tipos de dados
# 6. Validate data types
# ------------------------------------------------------------

expected_data_types = {
    business_key: T.StringType(),
    "senior_citizen": T.IntegerType(),
    "tenure": T.IntegerType(),
    "monthly_charges": T.DecimalType(12, 2),
    "total_charges": T.DecimalType(12, 2),
    target_column: T.StringType(),
    imputation_flag: T.BooleanType()
}

type_mismatches = {}

for column_name, expected_type in expected_data_types.items():

    actual_type = df_silver.schema[column_name].dataType

    if actual_type != expected_type:
        type_mismatches[column_name] = {
            "expected": expected_type.simpleString(),
            "actual": actual_type.simpleString()
        }

if type_mismatches:
    raise TypeError(
        f"Tipos de dados divergentes / Data type mismatches: "
        f"{type_mismatches}"
    )

# ------------------------------------------------------------
# 7. Construir indicadores de validação
# 7. Build validation metrics
# ------------------------------------------------------------

validation_expressions = [

    # Total de registros
    # Total records

    F.count("*").alias("total_rows"),

    # Clientes distintos
    # Distinct customers

    F.countDistinct(
        F.col(business_key)
    ).alias("distinct_customers"),

    # Identificadores vazios
    # Blank identifiers

    F.count(
        F.when(
            F.trim(F.col(business_key)) == "",
            1
        )
    ).alias("blank_customer_ids"),

    # Clientes com cancelamento
    # Churned customers

    F.count(
        F.when(
            F.col(target_column) == positive_class,
            1
        )
    ).alias("churn_yes"),

    # Clientes sem cancelamento
    # Non-churned customers

    F.count(
        F.when(
            F.col(target_column) == negative_class,
            1
        )
    ).alias("churn_no"),

    # Valores inesperados na variável alvo
    # Unexpected target values

    F.count(
        F.when(
            ~F.col(target_column).isin(target_classes),
            1
        )
    ).alias("invalid_target_values"),

    # Registros imputados
    # Imputed records

    F.count(
        F.when(
            F.col(imputation_flag),
            1
        )
    ).alias("imputed_records"),

    # Indicadores de imputação nulos
    # Null imputation flags

    F.count(
        F.when(
            F.col(imputation_flag).isNull(),
            1
        )
    ).alias("null_imputation_flags"),

    # Imputações inconsistentes
    # Inconsistent imputations

    F.count(
        F.when(
            F.col(imputation_flag)
            & (
                (F.col("tenure") != 0)
                | (F.col("total_charges") != 0)
            ),
            1
        )
    ).alias("inconsistent_imputations"),

    # IDs de ingestão
    # Ingestion IDs

    F.countDistinct(
        F.col(ingestion_id_column)
    ).alias("ingestion_ids"),

    # IDs de transformação
    # Transformation IDs

    F.countDistinct(
        F.col(transformation_id_column)
    ).alias("transformation_ids")

]

# Contabilizar nulos nas colunas de negócio
# Count null values in business columns

validation_expressions.extend([

    F.count(
        F.when(
            F.col(column_name).isNull(),
            1
        )
    ).alias(f"null_{column_name}")

    for column_name in business_columns

])

# ------------------------------------------------------------
# 8. Executar a agregação
# 8. Execute aggregation
# ------------------------------------------------------------

validation_metrics = (
    df_silver
    .agg(*validation_expressions)
    .first()
    .asDict()
)

# ------------------------------------------------------------
# 9. Extrair os indicadores
# 9. Extract metrics
# ------------------------------------------------------------

actual_rows = validation_metrics["total_rows"]

distinct_customers = validation_metrics["distinct_customers"]

null_customer_ids = validation_metrics[
    f"null_{business_key}"
]

blank_customer_ids = validation_metrics["blank_customer_ids"]

duplicate_customer_ids = (
    actual_rows
    - null_customer_ids
    - distinct_customers
)

churn_yes = validation_metrics["churn_yes"]

churn_no = validation_metrics["churn_no"]

invalid_target_values = validation_metrics[
    "invalid_target_values"
]

imputed_records = validation_metrics["imputed_records"]

null_imputation_flags = validation_metrics[
    "null_imputation_flags"
]

inconsistent_imputations = validation_metrics[
    "inconsistent_imputations"
]

ingestion_ids = validation_metrics["ingestion_ids"]

transformation_ids = validation_metrics[
    "transformation_ids"
]

# ------------------------------------------------------------
# 10. Consolidar valores nulos
# 10. Consolidate null values
# ------------------------------------------------------------

business_null_counts = {
    column_name: validation_metrics[f"null_{column_name}"]
    for column_name in business_columns
}

business_null_values = sum(
    business_null_counts.values()
)

columns_with_nulls = {
    column_name: null_count
    for column_name, null_count in business_null_counts.items()
    if null_count > 0
}

# ------------------------------------------------------------
# 11. Calcular indicadores de churn
# 11. Calculate churn metrics
# ------------------------------------------------------------

churn_rate = (
    churn_yes / actual_rows * 100
    if actual_rows > 0
    else None
)

retention_rate = (
    churn_no / actual_rows * 100
    if actual_rows > 0
    else None
)

# ------------------------------------------------------------
# 12. Consolidar regras de validação
# 12. Consolidate validation rules
# ------------------------------------------------------------

validation_rules = {

    "row_count":
        actual_rows == expected_rows,

    "distinct_customers":
        distinct_customers == expected_rows,

    "total_columns":
        actual_total_columns == expected_total_columns,

    "technical_columns":
        actual_technical_columns == expected_technical_columns,

    "null_customer_ids":
        null_customer_ids == 0,

    "blank_customer_ids":
        blank_customer_ids == 0,

    "duplicate_customer_ids":
        duplicate_customer_ids == 0,

    "business_null_values":
        business_null_values == 0,

    "valid_target_values":
        invalid_target_values == 0,

    "churn_yes":
        churn_yes == expected_churn_yes,

    "churn_no":
        churn_no == expected_churn_no,

    "target_distribution":
        churn_yes + churn_no == actual_rows,

    "imputed_records":
        imputed_records == expected_imputed_records,

    "null_imputation_flags":
        null_imputation_flags == 0,

    "consistent_imputations":
        inconsistent_imputations == 0,

    "ingestion_ids":
        ingestion_ids == 1,

    "transformation_ids":
        transformation_ids == 1
}

failed_validations = [
    rule_name
    for rule_name, result in validation_rules.items()
    if not result
]

passed_validations = (
    len(validation_rules)
    - len(failed_validations)
)

# ------------------------------------------------------------
# 13. Relatório de validação
# 13. Validation report
# ------------------------------------------------------------

print("=" * 70)
print("Validação da camada Silver / Silver layer validation")
print("=" * 70)

print(f"Tabela / Table: {source_table}")
print(f"Tabela encontrada / Table found: {source_table_exists}")

print("-" * 70)

print(f"Registros esperados / Expected rows: {expected_rows}")
print(f"Registros encontrados / Actual rows: {actual_rows}")
print(f"Clientes distintos / Distinct customers: {distinct_customers}")

print("-" * 70)

print(f"Colunas de negócio / Business columns: {len(business_columns)}")
print(f"Colunas técnicas / Technical columns: {actual_technical_columns}")
print(f"Total de colunas / Total columns: {actual_total_columns}")

print(f"Colunas ausentes / Missing columns: {missing_business_columns}")
print(f"Metadados ausentes / Missing metadata: {missing_metadata_columns}")
print(f"Tipos divergentes / Type mismatches: {type_mismatches}")

print("-" * 70)

print(f"IDs nulos / Null IDs: {null_customer_ids}")
print(f"IDs vazios / Blank IDs: {blank_customer_ids}")
print(f"IDs duplicados / Duplicate IDs: {duplicate_customer_ids}")
print(f"Valores nulos / Null values: {business_null_values}")
print(f"Colunas com nulos / Columns with nulls: {columns_with_nulls}")

print("-" * 70)

print(f"Churn Yes: {churn_yes}")
print(f"Churn No: {churn_no}")

if actual_rows > 0:
    print(f"Taxa de churn / Churn rate: {churn_rate:.4f}%")
    print(f"Taxa de retenção / Retention rate: {retention_rate:.4f}%")

print(f"Valores inválidos / Invalid target values: {invalid_target_values}")

print("-" * 70)

print(f"Registros imputados / Imputed records: {imputed_records}")
print(f"Imputações inconsistentes / Inconsistent imputations: "
      f"{inconsistent_imputations}")

print(f"IDs de ingestão / Ingestion IDs: {ingestion_ids}")
print(f"IDs de transformação / Transformation IDs: {transformation_ids}")

print("-" * 70)

print(f"Validações realizadas / Total validations: "
      f"{len(validation_rules)}")

print(f"Validações aprovadas / Passed validations: "
      f"{passed_validations}")

print(f"Validações reprovadas / Failed validations: "
      f"{len(failed_validations)}")

print(f"Regras reprovadas / Failed rules: {failed_validations}")

# ------------------------------------------------------------
# 14. Controle de qualidade
# 14. Quality gate
# ------------------------------------------------------------

if failed_validations:
    raise ValueError(
        f"Falha na validação da origem / "
        f"Source validation failed: {failed_validations}"
    )

silver_source_validated = True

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
# 05. Preparação do DataFrame analítico
# 05. Analytical DataFrame preparation
# ============================================================

# ------------------------------------------------------------
# 1. Validar os pré-requisitos
# 1. Validate prerequisites
# ------------------------------------------------------------

analytical_dataframe_ready = False

if not globals().get("silver_source_validated", False):
    raise RuntimeError(
        "Origem Silver não validada / "
        "Silver source not validated"
    )

# ------------------------------------------------------------
# 2. Definir limite para conversão em Pandas
# 2. Define Pandas conversion limit
# ------------------------------------------------------------

max_pandas_rows = 100000

if actual_rows > max_pandas_rows:
    raise MemoryError(
        f"Quantidade de registros acima do limite definido / "
        f"Row count exceeds configured limit: {actual_rows}"
    )

# ------------------------------------------------------------
# 3. Selecionar as colunas de negócio
# 3. Select business columns
# ------------------------------------------------------------

df_business_spark = df_silver.select(
    *business_columns
)

# Validar a seleção das colunas
# Validate column selection

if df_business_spark.columns != business_columns:
    raise ValueError(
        "Seleção de colunas divergente / "
        "Column selection mismatch"
    )

# ------------------------------------------------------------
# 4. Converter o DataFrame Spark para Pandas
# 4. Convert Spark DataFrame to Pandas
# ------------------------------------------------------------

df_original = (
    df_business_spark
    .orderBy(business_key)
    .toPandas()
)

# ------------------------------------------------------------
# 5. Criar DataFrame de trabalho
# 5. Create working DataFrame
# ------------------------------------------------------------

# Preservar o DataFrame original
# Preserve the original DataFrame

df_eda = df_original.copy(deep=True)

# ------------------------------------------------------------
# 6. Registrar os tipos originais
# 6. Record original data types
# ------------------------------------------------------------

original_dtypes = (
    df_original
    .dtypes
    .astype(str)
    .to_dict()
)

# ------------------------------------------------------------
# 7. Configurar o identificador
# 7. Configure the identifier
# ------------------------------------------------------------

df_eda[business_key] = (
    df_eda[business_key]
    .astype("string")
)

# ------------------------------------------------------------
# 8. Converter as variáveis monetárias
# 8. Convert monetary variables
# ------------------------------------------------------------

monetary_columns = [
    "monthly_charges",
    "total_charges"
]

for column_name in monetary_columns:

    df_eda[column_name] = (
        pd.to_numeric(
            df_eda[column_name],
            errors="raise"
        )
        .astype("float64")
    )

# ------------------------------------------------------------
# 9. Configurar o tempo de permanência
# 9. Configure customer tenure
# ------------------------------------------------------------

df_eda["tenure"] = (
    pd.to_numeric(
        df_eda["tenure"],
        errors="raise"
    )
    .astype("int64")
)

# ------------------------------------------------------------
# 10. Configurar variáveis categóricas
# 10. Configure categorical variables
# ------------------------------------------------------------

for column_name in categorical_columns:

    df_eda[column_name] = (
        df_eda[column_name]
        .astype("category")
    )

# ------------------------------------------------------------
# 11. Configurar a variável alvo
# 11. Configure the target variable
# ------------------------------------------------------------

df_eda[target_column] = pd.Categorical(
    df_eda[target_column],
    categories=target_classes,
    ordered=False
)

# ------------------------------------------------------------
# 12. Registrar os tipos analíticos
# 12. Record analytical data types
# ------------------------------------------------------------

analytical_dtypes = (
    df_eda
    .dtypes
    .astype(str)
    .to_dict()
)

# ------------------------------------------------------------
# 13. Validar a preservação dos valores monetários
# 13. Validate monetary value preservation
# ------------------------------------------------------------

monetary_validation = {}

for column_name in monetary_columns:

    original_values = (
        df_original[column_name]
        .map(lambda value: int(value * 100))
        .to_numpy(dtype="int64")
    )

    converted_values = np.rint(
        df_eda[column_name].to_numpy() * 100
    ).astype("int64")

    monetary_validation[column_name] = (
        np.array_equal(
            original_values,
            converted_values
        )
    )

# ------------------------------------------------------------
# 14. Validar a integridade dos registros
# 14. Validate record integrity
# ------------------------------------------------------------

pandas_rows = len(df_eda)

pandas_columns = len(df_eda.columns)

pandas_distinct_customers = (
    df_eda[business_key].nunique()
)

pandas_duplicate_ids = (
    df_eda[business_key].duplicated().sum()
)

pandas_null_values = (
    df_eda.isna().sum().sum()
)

pandas_churn_yes = (
    df_eda[target_column] == positive_class
).sum()

pandas_churn_no = (
    df_eda[target_column] == negative_class
).sum()

# Validar a preservação dos identificadores
# Validate identifier preservation

customer_ids_preserved = (
    df_original[business_key].astype("string")
    .equals(df_eda[business_key])
)

# Validar a preservação das variáveis categóricas
# Validate categorical variable preservation

categorical_values_preserved = all(

    df_original[column_name]
    .astype("string")
    .equals(
        df_eda[column_name].astype("string")
    )

    for column_name in categorical_columns + [target_column]

)

# Validar a preservação do tempo de permanência
# Validate tenure preservation

tenure_preserved = np.array_equal(
    df_original["tenure"].to_numpy(),
    df_eda["tenure"].to_numpy()
)

# Validar a ausência de metadados técnicos
# Validate absence of technical metadata

technical_columns_in_eda = [
    column_name
    for column_name in df_eda.columns
    if column_name.startswith("_")
]

# ------------------------------------------------------------
# 15. Calcular o consumo de memória
# 15. Calculate memory usage
# ------------------------------------------------------------

original_memory_mb = (
    df_original
    .memory_usage(deep=True)
    .sum() / (1024 ** 2)
)

analytical_memory_mb = (
    df_eda
    .memory_usage(deep=True)
    .sum() / (1024 ** 2)
)

memory_reduction_pct = (
    (original_memory_mb - analytical_memory_mb)
    / original_memory_mb
    * 100
    if original_memory_mb > 0
    else 0
)

# ------------------------------------------------------------
# 16. Construir relatório de tipos
# 16. Build data type report
# ------------------------------------------------------------

dtype_report = pd.DataFrame({

    "column_name": business_columns,

    "original_dtype": [
        original_dtypes[column_name]
        for column_name in business_columns
    ],

    "analytical_dtype": [
        analytical_dtypes[column_name]
        for column_name in business_columns
    ],

    "analytical_role": [

        "identifier"
        if column_name == business_key

        else "target"
        if column_name == target_column

        else "numerical"
        if column_name in numerical_columns

        else "binary"
        if column_name in binary_columns

        else "multiclass"

        for column_name in business_columns
    ]
})

# ------------------------------------------------------------
# 17. Consolidar as validações
# 17. Consolidate validations
# ------------------------------------------------------------

conversion_validations = {

    "row_count":
        pandas_rows == actual_rows,

    "column_count":
        pandas_columns == expected_business_columns,

    "column_order":
        list(df_eda.columns) == business_columns,

    "distinct_customers":
        pandas_distinct_customers == distinct_customers,

    "duplicate_ids":
        pandas_duplicate_ids == 0,

    "null_values":
        pandas_null_values == 0,

    "customer_ids_preserved":
        customer_ids_preserved,

    "categorical_values_preserved":
        categorical_values_preserved,

    "tenure_preserved":
        tenure_preserved,

    "monthly_charges_preserved":
        monetary_validation["monthly_charges"],

    "total_charges_preserved":
        monetary_validation["total_charges"],

    "churn_yes":
        pandas_churn_yes == churn_yes,

    "churn_no":
        pandas_churn_no == churn_no,

    "technical_columns_removed":
        len(technical_columns_in_eda) == 0
}

failed_conversion_validations = [
    rule_name
    for rule_name, result in conversion_validations.items()
    if not result
]

passed_conversion_validations = (
    len(conversion_validations)
    - len(failed_conversion_validations)
)

# ------------------------------------------------------------
# 18. Relatório de execução
# 18. Execution report
# ------------------------------------------------------------

print("=" * 70)
print("DataFrame analítico / Analytical DataFrame")
print("=" * 70)

print(f"Registros Spark / Spark rows: {actual_rows}")
print(f"Registros Pandas / Pandas rows: {pandas_rows}")
print(f"Colunas de negócio / Business columns: {pandas_columns}")

print("-" * 70)

print(f"Clientes distintos / Distinct customers: "
      f"{pandas_distinct_customers}")

print(f"IDs duplicados / Duplicate IDs: {pandas_duplicate_ids}")
print(f"Valores nulos / Null values: {pandas_null_values}")
print(f"Metadados técnicos / Technical metadata: "
      f"{technical_columns_in_eda}")

print("-" * 70)

print(f"Churn Yes: {pandas_churn_yes}")
print(f"Churn No: {pandas_churn_no}")

print("-" * 70)

print(f"Identificadores preservados / IDs preserved: "
      f"{customer_ids_preserved}")

print(f"Categorias preservadas / Categories preserved: "
      f"{categorical_values_preserved}")

print(f"Tenure preservado / Tenure preserved: "
      f"{tenure_preserved}")

print(f"Monthly charges: {monetary_validation['monthly_charges']}")
print(f"Total charges: {monetary_validation['total_charges']}")

print("-" * 70)
print("Consumo de memória / Memory usage")
print("-" * 70)

print(f"Original: {original_memory_mb:.4f} MB")
print(f"Analítico / Analytical: {analytical_memory_mb:.4f} MB")
print(f"Redução / Reduction: {memory_reduction_pct:.2f}%")

print("-" * 70)

print(f"Validações realizadas / Total validations: "
      f"{len(conversion_validations)}")

print(f"Validações aprovadas / Passed validations: "
      f"{passed_conversion_validations}")

print(f"Validações reprovadas / Failed validations: "
      f"{len(failed_conversion_validations)}")

print(f"Regras reprovadas / Failed rules: "
      f"{failed_conversion_validations}")

# ------------------------------------------------------------
# 19. Controle de qualidade
# 19. Quality gate
# ------------------------------------------------------------

if failed_conversion_validations:
    raise ValueError(
        f"Falha na conversão / Conversion failed: "
        f"{failed_conversion_validations}"
    )

analytical_dataframe_ready = True

print("=" * 70)
print("Status: SUCCESS")
print("=" * 70)

# ------------------------------------------------------------
# 20. Exibir relatório de tipos e amostra dos dados
# 20. Display data type report and data sample
# ------------------------------------------------------------

display(dtype_report)

display(df_eda.head(preview_rows))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 06. Estatística descritiva das variáveis numéricas
# 06. Descriptive statistics of numerical variables
# ============================================================

# ------------------------------------------------------------
# 1. Validar os pré-requisitos
# 1. Validate prerequisites
# ------------------------------------------------------------

descriptive_statistics_completed = False

if not globals().get("analytical_dataframe_ready", False):
    raise RuntimeError(
        "DataFrame analítico não preparado / "
        "Analytical DataFrame not ready"
    )

# ------------------------------------------------------------
# 2. Selecionar as variáveis numéricas
# 2. Select numerical variables
# ------------------------------------------------------------

df_numerical = df_eda[numerical_columns].copy()

# Validar a quantidade de registros
# Validate row count

if len(df_numerical) != expected_rows:
    raise ValueError(
        "Quantidade de registros divergente / "
        "Row count mismatch"
    )

# Validar os tipos numéricos
# Validate numerical data types

invalid_numerical_types = [
    column_name
    for column_name in numerical_columns
    if not pd.api.types.is_numeric_dtype(
        df_numerical[column_name]
    )
]

if invalid_numerical_types:
    raise TypeError(
        f"Tipos não numéricos / Non-numerical types: "
        f"{invalid_numerical_types}"
    )

# Validar valores ausentes e infinitos
# Validate missing and infinite values

if not np.isfinite(df_numerical.to_numpy()).all():
    raise ValueError(
        "Valores numéricos inválidos / Invalid numerical values"
    )

# ------------------------------------------------------------
# 3. Definir função de estatística descritiva
# 3. Define descriptive statistics function
# ------------------------------------------------------------

def calculate_descriptive_statistics(series):
    """
    PT-BR:
    Calcula medidas de tendência central, dispersão,
    posição e forma de uma variável numérica.

    EN:
    Calculates central tendency, dispersion,
    position and shape measures for a numerical variable.
    """

    # Remover valores ausentes para os cálculos
    # Remove missing values for calculations

    valid_series = series.dropna()

    if valid_series.empty:
        raise ValueError(
            "Série sem valores válidos / No valid observations"
        )

    # Medidas de tendência central
    # Central tendency measures

    mean_value = valid_series.mean()

    median_value = valid_series.median()

    mode_values = valid_series.mode()

    mode_value = (
        mode_values.iloc[0]
        if len(mode_values) == 1
        else np.nan
    )

    mode_frequency = (
        valid_series.value_counts().max()
    )

    # Medidas de dispersão amostral
    # Sample dispersion measures

    std_value = valid_series.std(ddof=1)

    variance_value = valid_series.var(ddof=1)

    min_value = valid_series.min()

    max_value = valid_series.max()

    range_value = max_value - min_value

    # Medidas de posição
    # Position measures

    quantiles = valid_series.quantile([
        0.05,
        0.25,
        0.50,
        0.75,
        0.95,
        0.99
    ])

    p05_value = quantiles.loc[0.05]

    q1_value = quantiles.loc[0.25]

    q3_value = quantiles.loc[0.75]

    p95_value = quantiles.loc[0.95]

    p99_value = quantiles.loc[0.99]

    # Intervalo interquartil
    # Interquartile range

    iqr_value = q3_value - q1_value

    # Coeficiente de variação percentual
    # Coefficient of variation percentage

    coefficient_variation = (
        std_value / mean_value * 100
        if mean_value > 0
        else np.nan
    )

    # Assimetria
    # Skewness

    skewness_value = valid_series.skew()

    # Excesso de curtose de Fisher
    # Fisher excess kurtosis

    kurtosis_value = valid_series.kurt()

    # Consolidar os resultados
    # Consolidate results

    return {
        "variable": series.name,
        "count": len(valid_series),
        "missing": series.isna().sum(),
        "distinct_values": valid_series.nunique(),
        "zero_values": (valid_series == 0).sum(),
        "mean": mean_value,
        "median": median_value,
        "mode": mode_value,
        "mode_count": len(mode_values),
        "mode_frequency": mode_frequency,
        "std": std_value,
        "variance": variance_value,
        "min": min_value,
        "p05": p05_value,
        "q1": q1_value,
        "q3": q3_value,
        "p95": p95_value,
        "p99": p99_value,
        "max": max_value,
        "range": range_value,
        "iqr": iqr_value,
        "cv_pct": coefficient_variation,
        "skewness": skewness_value,
        "kurtosis": kurtosis_value
    }

# ------------------------------------------------------------
# 4. Calcular as estatísticas
# 4. Calculate statistics
# ------------------------------------------------------------

numerical_statistics = pd.DataFrame([

    calculate_descriptive_statistics(
        df_numerical[column_name]
    )

    for column_name in numerical_columns

])

# ------------------------------------------------------------
# 5. Organizar medidas de tendência central
# 5. Organize central tendency measures
# ------------------------------------------------------------

central_tendency_report = numerical_statistics[[
    "variable",
    "count",
    "missing",
    "distinct_values",
    "zero_values",
    "mean",
    "median",
    "mode",
    "mode_count",
    "mode_frequency"
]].copy()

# ------------------------------------------------------------
# 6. Organizar medidas de dispersão
# 6. Organize dispersion measures
# ------------------------------------------------------------

dispersion_report = numerical_statistics[[
    "variable",
    "std",
    "variance",
    "range",
    "iqr",
    "cv_pct"
]].copy()

# ------------------------------------------------------------
# 7. Organizar medidas de posição
# 7. Organize position measures
# ------------------------------------------------------------

position_report = numerical_statistics[[
    "variable",
    "min",
    "p05",
    "q1",
    "median",
    "q3",
    "p95",
    "p99",
    "max"
]].copy()

# ------------------------------------------------------------
# 8. Organizar medidas de forma
# 8. Organize distribution shape measures
# ------------------------------------------------------------

shape_report = numerical_statistics[[
    "variable",
    "mean",
    "median",
    "skewness",
    "kurtosis"
]].copy()

# ------------------------------------------------------------
# 9. Validar a consistência estatística
# 9. Validate statistical consistency
# ------------------------------------------------------------

statistics_validations = {

    "variable_count":
        len(numerical_statistics) == len(numerical_columns),

    "row_count":
        (numerical_statistics["count"] == expected_rows).all(),

    "missing_values":
        (numerical_statistics["missing"] == 0).all(),

    "non_negative_values":
        (numerical_statistics["min"] >= 0).all(),

    "valid_mean":
        (
            (numerical_statistics["mean"]
             >= numerical_statistics["min"])
            &
            (numerical_statistics["mean"]
             <= numerical_statistics["max"])
        ).all(),

    "valid_percentiles":
        (
            np.diff(
                position_report.drop(
                    columns="variable"
                ).to_numpy(),
                axis=1
            ) >= 0
        ).all(),

    "valid_std":
        (numerical_statistics["std"] >= 0).all(),

    "valid_variance":
        (numerical_statistics["variance"] >= 0).all(),

    "valid_iqr":
        (numerical_statistics["iqr"] >= 0).all(),

    "valid_range":
        (numerical_statistics["range"] >= 0).all(),

    "variance_std_consistency":
        np.allclose(
            numerical_statistics["variance"],
            numerical_statistics["std"] ** 2
        ),

    "finite_shape_measures":
        np.isfinite(
            numerical_statistics[
                ["skewness", "kurtosis"]
            ].to_numpy()
        ).all()
}

failed_statistics_validations = [

    rule_name

    for rule_name, result
    in statistics_validations.items()

    if not result

]

# ------------------------------------------------------------
# 10. Relatório de execução
# 10. Execution report
# ------------------------------------------------------------

print("=" * 70)
print("Estatística descritiva / Descriptive statistics")
print("=" * 70)

print(
    f"Registros analisados / Analyzed rows: "
    f"{len(df_numerical)}"
)

print(
    f"Variáveis numéricas / Numerical variables: "
    f"{len(numerical_columns)}"
)

print(
    f"Medidas por variável / Measures per variable: "
    f"{len(numerical_statistics.columns) - 1}"
)

print("-" * 70)

for _, row in numerical_statistics.iterrows():

    print(f"Variável / Variable: {row['variable']}")

    print(f"  Média / Mean: {row['mean']:.4f}")

    print(f"  Mediana / Median: {row['median']:.4f}")

    print(f"  Desvio padrão / Std: {row['std']:.4f}")

    print(f"  Mínimo / Minimum: {row['min']:.4f}")

    print(f"  Máximo / Maximum: {row['max']:.4f}")

    print(f"  Assimetria / Skewness: {row['skewness']:.4f}")

    print(f"  Curtose / Kurtosis: {row['kurtosis']:.4f}")

    print("-" * 70)

print(
    f"Validações realizadas / Total validations: "
    f"{len(statistics_validations)}"
)

print(
    f"Validações aprovadas / Passed validations: "
    f"{len(statistics_validations) - len(failed_statistics_validations)}"
)

print(
    f"Validações reprovadas / Failed validations: "
    f"{len(failed_statistics_validations)}"
)

print(
    f"Regras reprovadas / Failed rules: "
    f"{failed_statistics_validations}"
)

# ------------------------------------------------------------
# 11. Controle de qualidade
# 11. Quality gate
# ------------------------------------------------------------

if failed_statistics_validations:
    raise ValueError(
        f"Estatísticas inconsistentes / "
        f"Inconsistent statistics: "
        f"{failed_statistics_validations}"
    )

descriptive_statistics_completed = True

print("=" * 70)
print("Status: SUCCESS")
print("=" * 70)

# ------------------------------------------------------------
# 12. Exibir tabelas estatísticas
# 12. Display statistical tables
# ------------------------------------------------------------

print("\n01. Tendência central / Central tendency")

display(
    central_tendency_report.round(decimal_places)
)

print("\n02. Dispersão / Dispersion")

display(
    dispersion_report.round(decimal_places)
)

print("\n03. Medidas de posição / Position measures")

display(
    position_report.round(decimal_places)
)

print("\n04. Forma da distribuição / Distribution shape")

display(
    shape_report.round(decimal_places)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ---
# 
# # PT-BR | Interpretação da estatística descritiva
# 
# ## 1. Visão geral
# 
# A análise descritiva contemplou 7.043 clientes e três variáveis
# numéricas, considerando os dados previamente tratados e
# validados na camada Silver.
# 
# Foram calculadas 23 medidas por variável, abrangendo tendência
# central, dispersão, posição e forma das distribuições.
# 
# As 12 validações de consistência estatística foram aprovadas.
# 
# ## 2. Resumo estatístico
# 
# | Indicador | Tenure | Monthly Charges | Total Charges |
# |---|---:|---:|---:|
# | Registros | 7.043 | 7.043 | 7.043 |
# | Valores ausentes | 0 | 0 | 0 |
# | Valores distintos | 73 | 1.585 | 6.531 |
# | Valores iguais a zero | 11 | 0 | 11 |
# | Média | 32,37 | 64,76 | 2.279,73 |
# | Mediana | 29,00 | 70,35 | 1.394,55 |
# | Desvio padrão | 24,56 | 30,09 | 2.266,79 |
# | Mínimo | 0 | 18,25 | 0,00 |
# | Máximo | 72 | 118,75 | 8.684,80 |
# | Amplitude | 72 | 100,50 | 8.684,80 |
# | Intervalo interquartil | 46,00 | 54,35 | 3.388,05 |
# | Coeficiente de variação | 75,87% | 46,46% | 99,43% |
# | Assimetria | 0,2395 | -0,2205 | 0,9632 |
# | Excesso de curtose | -1,3874 | -1,2573 | -0,2286 |
# 
# ## 3. Tempo de permanência — Tenure
# 
# O tempo médio de permanência foi de 32,37 meses, com mediana
# de 29 meses e valores entre zero e 72 meses.
# 
# A variável apresentou dispersão relativa de 75,87% e assimetria
# levemente positiva.
# 
# A permanência de um mês foi o valor mais frequente, representando
# 613 clientes, aproximadamente 8,70% da base analisada.
# 
# Esse comportamento justifica investigar a associação entre os
# primeiros meses de relacionamento e o cancelamento dos serviços.
# 
# ## 4. Cobranças mensais — Monthly Charges
# 
# A cobrança mensal média foi de 64,76, com mediana de 70,35
# e valores entre 18,25 e 118,75.
# 
# O coeficiente de variação foi de 46,46%, apresentando a menor
# dispersão relativa entre as variáveis numéricas analisadas.
# 
# A distribuição apresentou assimetria levemente negativa.
# 
# As diferenças observadas podem estar associadas aos serviços,
# tecnologias de acesso e características dos contratos, hipóteses
# que serão investigadas nas análises seguintes.
# 
# ## 5. Cobranças acumuladas — Total Charges
# 
# A cobrança acumulada apresentou média de 2.279,73 e mediana
# de 1.394,55.
# 
# O coeficiente de variação de 99,43% representa a maior dispersão
# relativa entre as variáveis analisadas.
# 
# A assimetria positiva de 0,9632 indica maior extensão da
# distribuição em direção aos valores elevados.
# 
# Foram identificados dois valores modais, ambos com frequência
# de 11 registros.
# 
# Os 11 valores iguais a zero correspondem aos registros tratados
# pela regra de negócio BR-001 na camada Silver.
# 
# A influência desse tratamento deverá ser considerada durante
# a interpretação estatística e a modelagem preditiva.
# 
# ## 6. Implicações para Ciência de Dados
# 
# Os resultados indicam a necessidade de investigar:
# 
# - Associações entre permanência e cancelamento.
# - Relação entre mensalidade e churn.
# - Correlação entre as variáveis numéricas.
# - Possível multicolinearidade.
# - Distribuições e valores extremos.
# - Necessidade de escalonamento ou transformação de variáveis.
# - Potenciais atributos derivados.
# - Impacto dos valores imputados.
# 
# ## 7. Limitações da análise
# 
# A análise descritiva caracteriza a distribuição das variáveis
# individualmente.
# 
# Os resultados apresentados ainda não permitem estabelecer
# relações causais, determinar a importância preditiva das
# variáveis ou concluir quais fatores explicam o churn.
# 
# Essas hipóteses serão investigadas nas etapas subsequentes.
# 
# ---
# 
# # EN | Interpretation of descriptive statistics
# 
# ## 1. Overview
# 
# The descriptive analysis covered 7,043 customers and three
# numerical variables using data previously cleansed and
# validated in the Silver layer.
# 
# A total of 23 measures were calculated for each variable,
# covering central tendency, dispersion, position and
# distribution shape.
# 
# All 12 statistical consistency checks were passed.
# 
# ## 2. Statistical summary
# 
# | Metric | Tenure | Monthly Charges | Total Charges |
# |---|---:|---:|---:|
# | Records | 7,043 | 7,043 | 7,043 |
# | Missing values | 0 | 0 | 0 |
# | Distinct values | 73 | 1,585 | 6,531 |
# | Zero values | 11 | 0 | 11 |
# | Mean | 32.37 | 64.76 | 2,279.73 |
# | Median | 29.00 | 70.35 | 1,394.55 |
# | Standard deviation | 24.56 | 30.09 | 2,266.79 |
# | Minimum | 0 | 18.25 | 0.00 |
# | Maximum | 72 | 118.75 | 8,684.80 |
# | Range | 72 | 100.50 | 8,684.80 |
# | Interquartile range | 46.00 | 54.35 | 3,388.05 |
# | Coefficient of variation | 75.87% | 46.46% | 99.43% |
# | Skewness | 0.2395 | -0.2205 | 0.9632 |
# | Excess kurtosis | -1.3874 | -1.2573 | -0.2286 |
# 
# ## 3. Customer tenure
# 
# Average customer tenure was 32.37 months, with a median
# of 29 months and values ranging from zero to 72 months.
# 
# The variable showed a coefficient of variation of 75.87%
# and slightly positive skewness.
# 
# One month was the most frequent tenure value, accounting
# for 613 customers, approximately 8.70% of the dataset.
# 
# This finding supports further investigation of the association
# between early customer tenure and service cancellation.
# 
# ## 4. Monthly charges
# 
# Average monthly charges were 64.76, with a median of 70.35
# and values ranging from 18.25 to 118.75.
# 
# The coefficient of variation was 46.46%, representing the
# lowest relative dispersion among the numerical variables.
# 
# The distribution showed slightly negative skewness.
# 
# The observed differences may be associated with subscribed
# services, access technologies and contract characteristics.
# These hypotheses will be investigated in subsequent analyses.
# 
# ## 5. Total charges
# 
# Total charges showed a mean of 2,279.73 and a median
# of 1,394.55.
# 
# The coefficient of variation of 99.43% represents the
# highest relative dispersion among the analyzed variables.
# 
# Positive skewness of 0.9632 indicates a distribution
# extending toward higher values.
# 
# Two modal values were identified, each occurring 11 times.
# 
# The 11 zero values correspond to records treated under
# business rule BR-001 in the Silver layer.
# 
# The influence of this treatment should be considered
# during statistical interpretation and predictive modeling.
# 
# ## 6. Implications for Data Science
# 
# The results support further investigation of:
# 
# - Associations between customer tenure and churn.
# - Relationships between monthly charges and churn.
# - Correlation among numerical variables.
# - Potential multicollinearity.
# - Distributions and extreme values.
# - Potential scaling or variable transformations.
# - Feature engineering opportunities.
# - Impact of imputed values.
# 
# ## 7. Analytical limitations
# 
# Descriptive statistics characterize the individual
# distributions of the variables.
# 
# The current findings do not establish causal relationships,
# determine predictive feature importance or identify the
# factors explaining customer churn.
# 
# These hypotheses will be investigated in subsequent stages.
# 
# ---


# CELL ********************

# ============================================================
# 08. Distribuição da variável alvo
# 08. Target variable distribution
# ============================================================

# ------------------------------------------------------------
# 1. Validar os pré-requisitos
# 1. Validate prerequisites
# ------------------------------------------------------------

target_distribution_completed = False

if not globals().get("analytical_dataframe_ready", False):
    raise RuntimeError(
        "DataFrame analítico não preparado / "
        "Analytical DataFrame not ready"
    )

if not globals().get("descriptive_statistics_completed", False):
    raise RuntimeError(
        "Estatística descritiva não concluída / "
        "Descriptive statistics not completed"
    )

# ------------------------------------------------------------
# 2. Selecionar a variável alvo
# 2. Select the target variable
# ------------------------------------------------------------

target_series = df_eda[target_column].copy()

total_customers = len(target_series)

# Validar a quantidade de registros
# Validate record count

if total_customers != expected_rows:
    raise ValueError(
        "Quantidade de registros divergente / "
        "Row count mismatch"
    )

# Validar valores ausentes
# Validate missing values

if target_series.isna().any():
    raise ValueError(
        "Variável alvo com valores ausentes / "
        "Target variable contains missing values"
    )

# Validar as classes observadas
# Validate observed classes

observed_classes = set(
    target_series.unique().tolist()
)

if observed_classes != set(target_classes):
    raise ValueError(
        f"Classes inesperadas / Unexpected classes: "
        f"{observed_classes}"
    )

# ------------------------------------------------------------
# 3. Calcular a frequência absoluta
# 3. Calculate absolute frequency
# ------------------------------------------------------------

class_counts = (
    target_series
    .value_counts()
    .reindex(target_classes, fill_value=0)
    .astype("int64")
)

# ------------------------------------------------------------
# 4. Calcular a frequência relativa
# 4. Calculate relative frequency
# ------------------------------------------------------------

class_percentages = (
    class_counts / total_customers * 100
)

# ------------------------------------------------------------
# 5. Construir a tabela de distribuição
# 5. Build the distribution table
# ------------------------------------------------------------

target_distribution = pd.DataFrame({

    "churn": target_classes,

    "customer_count": class_counts.to_numpy(),

    "percentage": class_percentages.to_numpy(),

    "class_type": [
        "Negative",
        "Positive"
    ],

    "description_pt": [
        "Sem cancelamento",
        "Com cancelamento"
    ],

    "description_en": [
        "Non-churned",
        "Churned"
    ]
})

# ------------------------------------------------------------
# 6. Calcular indicadores de negócio
# 6. Calculate business indicators
# ------------------------------------------------------------

churn_customers = int(
    class_counts.loc[positive_class]
)

retained_customers = int(
    class_counts.loc[negative_class]
)

eda_churn_rate = (
    churn_customers / total_customers * 100
)

eda_retention_rate = (
    retained_customers / total_customers * 100
)

# ------------------------------------------------------------
# 7. Analisar o desbalanceamento das classes
# 7. Analyze class imbalance
# ------------------------------------------------------------

majority_class = class_counts.idxmax()

minority_class = class_counts.idxmin()

majority_count = int(class_counts.max())

minority_count = int(class_counts.min())

if minority_count == 0:
    raise ValueError(
        "Classe minoritária sem registros / "
        "Minority class has no records"
    )

# Calcular a razão de desbalanceamento
# Calculate the imbalance ratio

imbalance_ratio = (
    majority_count / minority_count
)

# Calcular a diferença em pontos percentuais
# Calculate the percentage-point difference

percentage_point_gap = abs(
    eda_retention_rate - eda_churn_rate
)

# ------------------------------------------------------------
# 8. Calcular referência de desempenho
# 8. Calculate performance baseline
# ------------------------------------------------------------

# Classificador que sempre prevê a classe majoritária
# Classifier that always predicts the majority class

majority_baseline_accuracy = (
    majority_count / total_customers * 100
)

majority_baseline_recall = (
    100.0
    if majority_class == positive_class
    else 0.0
)

# ------------------------------------------------------------
# 9. Validar os resultados
# 9. Validate results
# ------------------------------------------------------------

target_validations = {

    "total_customers":
        total_customers == expected_rows,

    "class_count":
        len(class_counts) == 2,

    "valid_classes":
        observed_classes == set(target_classes),

    "no_missing_values":
        target_series.isna().sum() == 0,

    "churn_customers":
        churn_customers == expected_churn_yes,

    "retained_customers":
        retained_customers == expected_churn_no,

    "absolute_frequency":
        class_counts.sum() == total_customers,

    "relative_frequency":
        np.isclose(
            class_percentages.sum(),
            100.0
        ),

    "churn_rate_consistency":
        np.isclose(
            eda_churn_rate,
            churn_rate
        ),

    "retention_rate_consistency":
        np.isclose(
            eda_retention_rate,
            retention_rate
        ),

    "valid_imbalance_ratio":
        imbalance_ratio >= 1,

    "valid_baseline":
        0 <= majority_baseline_accuracy <= 100
}

failed_target_validations = [
    rule_name
    for rule_name, result in target_validations.items()
    if not result
]

passed_target_validations = (
    len(target_validations)
    - len(failed_target_validations)
)

# ------------------------------------------------------------
# 10. Relatório de execução
# 10. Execution report
# ------------------------------------------------------------

print("=" * 70)
print("Distribuição da variável alvo / Target distribution")
print("=" * 70)

print(f"Variável alvo / Target variable: {target_column}")

print(f"Total de clientes / Total customers: {total_customers}")

print(f"Classes distintas / Distinct classes: {len(class_counts)}")

print("-" * 70)

print(
    f"Sem cancelamento / Non-churned: "
    f"{retained_customers}"
)

print(
    f"Com cancelamento / Churned: "
    f"{churn_customers}"
)

print(
    f"Taxa de churn / Churn rate: "
    f"{eda_churn_rate:.4f}%"
)

print(
    f"Taxa de retenção / Retention rate: "
    f"{eda_retention_rate:.4f}%"
)

print("-" * 70)
print("Desbalanceamento / Class imbalance")
print("-" * 70)

print(
    f"Classe majoritária / Majority class: "
    f"{majority_class}"
)

print(
    f"Classe minoritária / Minority class: "
    f"{minority_class}"
)

print(
    f"Razão de desbalanceamento / Imbalance ratio: "
    f"{imbalance_ratio:.4f}:1"
)

print(
    f"Diferença / Percentage-point gap: "
    f"{percentage_point_gap:.4f} p.p."
)

print("-" * 70)
print("Referência de desempenho / Performance baseline")
print("-" * 70)

print(
    f"Acurácia majoritária / Majority baseline accuracy: "
    f"{majority_baseline_accuracy:.4f}%"
)

print(
    f"Recall da classe positiva / Positive class recall: "
    f"{majority_baseline_recall:.4f}%"
)

print("-" * 70)

print(
    f"Validações realizadas / Total validations: "
    f"{len(target_validations)}"
)

print(
    f"Validações aprovadas / Passed validations: "
    f"{passed_target_validations}"
)

print(
    f"Validações reprovadas / Failed validations: "
    f"{len(failed_target_validations)}"
)

print(
    f"Regras reprovadas / Failed rules: "
    f"{failed_target_validations}"
)

# ------------------------------------------------------------
# 11. Controle de qualidade
# 11. Quality gate
# ------------------------------------------------------------

if failed_target_validations:
    raise ValueError(
        f"Falha na validação da distribuição / "
        f"Distribution validation failed: "
        f"{failed_target_validations}"
    )

print("=" * 70)
print("Validação / Validation: SUCCESS")
print("=" * 70)

# ------------------------------------------------------------
# 12. Exibir tabela de distribuição
# 12. Display distribution table
# ------------------------------------------------------------

display(
    target_distribution.round(decimal_places)
)

# ------------------------------------------------------------
# 13. Preparar os elementos gráficos
# 13. Prepare chart elements
# ------------------------------------------------------------

chart_labels = [
    "Sem cancelamento\nNon-churned",
    "Com cancelamento\nChurned"
]

chart_colors = [
    churn_palette[negative_class],
    churn_palette[positive_class]
]

chart_counts = [
    retained_customers,
    churn_customers
]

chart_percentages = [
    eda_retention_rate,
    eda_churn_rate
]

# ------------------------------------------------------------
# 14. Criar e configurar a figura
# 14. Create and configure the figure
# ------------------------------------------------------------

fig, axes = plt.subplots(
    nrows=1,
    ncols=2,
    figsize=(14, 7),
    gridspec_kw={
        "width_ratios": [1.1, 1]
    }
)

# Definir fundo da figura
# Set figure background

fig.patch.set_facecolor(
    project_colors["background"]
)

# Ajustar margens e espaçamento entre os gráficos
# Adjust margins and spacing between charts

fig.subplots_adjust(
    left=0.08,
    right=0.96,
    top=0.80,
    bottom=0.23,
    wspace=0.25
)

# Título principal
# Main title

fig.suptitle(
    "Distribuição de clientes por churn | "
    "Customer Churn Distribution",
    fontsize=17,
    fontweight="bold",
    color="#203040",
    y=0.96
)

# ------------------------------------------------------------
# 15. Gráfico de barras
# 15. Bar chart
# ------------------------------------------------------------

bars = axes[0].bar(
    chart_labels,
    chart_counts,
    color=chart_colors,
    width=0.55,
    edgecolor="none"
)

axes[0].set_title(
    "Frequência absoluta | Customer Count",
    fontsize=13,
    fontweight="bold",
    pad=18
)

axes[0].set_ylabel(
    "Clientes | Customers",
    fontsize=11
)

axes[0].set_ylim(
    0,
    max(chart_counts) * 1.25
)

# Configurar linhas de referência
# Configure reference gridlines

axes[0].grid(
    axis="y",
    linestyle="--",
    alpha=0.35
)

axes[0].grid(
    axis="x",
    visible=False
)

axes[0].set_axisbelow(True)

# Configurar tamanho dos rótulos
# Configure label size

axes[0].tick_params(
    axis="x",
    labelsize=10
)

axes[0].tick_params(
    axis="y",
    labelsize=10
)

# Adicionar os valores acima das barras
# Add values above the bars

for bar, count, percentage in zip(
    bars,
    chart_counts,
    chart_percentages
):

    axes[0].text(
        bar.get_x() + bar.get_width() / 2,
        bar.get_height() + max(chart_counts) * 0.025,
        f"{count:,}\n({percentage:.2f}%)",
        ha="center",
        va="bottom",
        fontsize=11,
        fontweight="bold",
        color="#203040"
    )

# ------------------------------------------------------------
# 16. Gráfico de rosca
# 16. Donut chart
# ------------------------------------------------------------

wedges, texts, autotexts = axes[1].pie(
    chart_counts,
    colors=chart_colors,
    startangle=90,
    counterclock=False,
    autopct="%1.2f%%",
    pctdistance=0.76,
    radius=1.05,
    wedgeprops={
        "width": 0.50,
        "edgecolor": "white",
        "linewidth": 3
    },
    textprops={
        "fontsize": 9,
        "fontweight": "bold",
        "color": "white"
    }
)

# Garantir proporção circular
# Ensure circular aspect ratio

axes[1].set_aspect("equal")

# Configurar título
# Configure title

axes[1].set_title(
    "Frequência relativa | Customer Share",
    fontsize=13,
    fontweight="bold",
    pad=18
)

# Inserir o total de clientes no centro
# Insert total customers in the center

axes[1].text(
    0,
    0.07,
    f"{total_customers:,}",
    ha="center",
    va="center",
    fontsize=21,
    fontweight="bold",
    color="#203040"
)

axes[1].text(
    0,
    -0.12,
    "Clientes | Customers",
    ha="center",
    va="center",
    fontsize=9,
    color=project_colors["neutral"]
)

# ------------------------------------------------------------
# 17. Configurar a legenda
# 17. Configure the legend
# ------------------------------------------------------------

fig.legend(
    handles=wedges,
    labels=[
        "Sem cancelamento | Non-churned",
        "Com cancelamento | Churned"
    ],
    loc="lower center",
    bbox_to_anchor=(0.5, 0.085),
    ncol=2,
    frameon=False,
    fontsize=10,
    handlelength=1.8,
    columnspacing=3
)

# ------------------------------------------------------------
# 18. Inserir fonte dos dados
# 18. Add data source
# ------------------------------------------------------------

fig.text(
    0.5,
    0.035,
    "Fonte | Source: IBM Telco Customer Churn "
    "• Microsoft Fabric • silver.customers",
    ha="center",
    va="center",
    fontsize=9,
    color=project_colors["neutral"]
)

# ------------------------------------------------------------
# 19. Exibir a visualização
# 19. Display visualization
# ------------------------------------------------------------

plt.show()

plt.close(fig)

# ------------------------------------------------------------
# 20. Registrar a conclusão da análise
# 20. Record analysis completion
# ------------------------------------------------------------

target_distribution_completed = True

print("=" * 70)
print("Visualização concluída / Visualization completed")
print(f"Gráficos gerados / Generated charts: {len(axes)}")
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
# # PT-BR | Análise da distribuição da variável alvo
# 
# ## 1. Objetivo
# 
# Analisar a distribuição da variável `churn`, identificar a
# proporção de clientes com e sem cancelamento e avaliar o
# desbalanceamento das classes e suas implicações para a
# modelagem preditiva.
# 
# ## 2. Distribuição dos clientes
# 
# A análise contemplou 7.043 clientes distintos, provenientes
# da tabela `silver.customers`.
# 
# | Classe | Descrição | Clientes | Percentual |
# |---|---|---:|---:|
# | No | Sem cancelamento | 5.174 | 73,4630% |
# | Yes | Com cancelamento | 1.869 | 26,5370% |
# | Total | Clientes analisados | 7.043 | 100,0000% |
# 
# Todas as 12 validações de consistência foram aprovadas.
# 
# ## 3. Interpretação de negócio
# 
# A proporção observada de cancelamentos foi de 26,54%,
# representando aproximadamente 27 clientes com cancelamento
# a cada 100 clientes presentes na base analisada.
# 
# A proporção de clientes sem cancelamento foi de 73,46%.
# 
# Esses resultados justificam o aprofundamento da investigação
# sobre os segmentos de clientes associados a maiores
# proporções de churn.
# 
# As próximas análises deverão considerar:
# 
# - Tempo de permanência.
# - Tipo de contrato.
# - Valor das cobranças mensais.
# - Métodos de pagamento.
# - Tecnologia de acesso à internet.
# - Serviços adicionais contratados.
# - Disponibilidade de suporte técnico.
# - Características demográficas.
# 
# A identificação dessas associações poderá apoiar a formulação
# de hipóteses para estratégias de retenção e segmentação
# de clientes.
# 
# ## 4. Desbalanceamento das classes
# 
# A variável alvo apresenta distribuição desbalanceada, com
# predominância da classe que representa clientes sem
# cancelamento.
# 
# | Indicador | Resultado |
# |---|---:|
# | Classe majoritária | No |
# | Classe minoritária | Yes |
# | Classe positiva | Yes |
# | Classe negativa | No |
# | Razão de desbalanceamento | 2,7683:1 |
# | Diferença entre classes | 46,9260 p.p. |
# 
# Para cada cliente com cancelamento, existem aproximadamente
# 2,77 clientes sem cancelamento na base analisada.
# 
# Esse comportamento deverá ser considerado durante o
# treinamento, a validação e a avaliação dos modelos preditivos.
# 
# ## 5. Referência inicial de desempenho
# 
# Como referência inicial, foi considerada uma estratégia
# de classificação que atribui a classe majoritária a todos
# os registros.
# 
# Essa estratégia produziria os seguintes resultados sobre
# a base completa.
# 
# | Indicador | Resultado |
# |---|---:|
# | Verdadeiros negativos | 5.174 |
# | Falsos positivos | 0 |
# | Falsos negativos | 1.869 |
# | Verdadeiros positivos | 0 |
# | Acurácia | 73,4630% |
# | Recall da classe positiva | 0,0000% |
# | Balanced Accuracy | 50,0000% |
# 
# Embora essa estratégia apresente uma acurácia de 73,46%,
# nenhum cliente com cancelamento seria identificado.
# 
# O resultado demonstra a limitação da acurácia como
# métrica isolada para este problema de classificação.
# 
# Essa referência possui finalidade exploratória.
# A comparação formal dos modelos deverá utilizar uma
# referência calculada sobre os respectivos conjuntos
# de avaliação.
# 
# ## 6. Implicações para Machine Learning
# 
# Durante a etapa de modelagem preditiva, deverão ser
# consideradas as seguintes práticas:
# 
# - Divisão estratificada dos conjuntos de dados, quando aplicável.
# - Validação cruzada estratificada.
# - Avaliação de modelos de referência.
# - Análise da matriz de confusão.
# - Avaliação de Precision.
# - Avaliação de Recall.
# - Avaliação de F1-Score.
# - Avaliação de ROC-AUC.
# - Avaliação de PR-AUC.
# - Avaliação da calibração das probabilidades.
# - Investigação de pesos de classes.
# - Avaliação de técnicas de reamostragem.
# - Ajuste do limiar de classificação.
# - Prevenção de vazamento de dados.
# 
# Eventuais técnicas de balanceamento deverão ser aplicadas
# exclusivamente aos dados de treinamento, respeitando as
# divisões de validação.
# 
# A necessidade dessas técnicas será determinada por meio
# da comparação experimental dos modelos.
# 
# ## 7. Impacto dos erros de classificação
# 
# ### Falso negativo — FN
# 
# Ocorre quando um cliente com cancelamento é classificado
# como um cliente sem cancelamento.
# 
# Esse erro pode representar uma oportunidade perdida
# de atuação preventiva por parte da empresa.
# 
# ### Falso positivo — FP
# 
# Ocorre quando um cliente sem cancelamento é classificado
# como um cliente com cancelamento.
# 
# Esse erro pode gerar custos desnecessários relacionados
# a campanhas de retenção, atendimento e concessão
# de benefícios.
# 
# A definição do modelo e do limiar de classificação deverá
# considerar o equilíbrio entre esses custos e os objetivos
# de negócio.
# 
# ## 8. Limitações da análise
# 
# Os percentuais apresentados representam a distribuição
# observada na base de dados analisada.
# 
# A ausência de uma série histórica completa de movimentações
# da carteira limita a avaliação da evolução temporal do churn.
# 
# Os resultados desta etapa não estabelecem relações causais,
# não identificam individualmente clientes em risco e não
# representam o desempenho de um modelo preditivo treinado.
# 
# ---
# 
# # EN | Target variable distribution analysis
# 
# ## 1. Objective
# 
# Analyze the distribution of the `churn` variable, identify
# the proportion of churned and non-churned customers and
# assess class imbalance and its implications for predictive
# modeling.
# 
# ## 2. Customer distribution
# 
# The analysis covered 7,043 distinct customers obtained
# from the `silver.customers` table.
# 
# | Class | Description | Customers | Percentage |
# |---|---|---:|---:|
# | No | Non-churned | 5,174 | 73.4630% |
# | Yes | Churned | 1,869 | 26.5370% |
# | Total | Analyzed customers | 7,043 | 100.0000% |
# 
# All 12 consistency checks were passed.
# 
# ## 3. Business interpretation
# 
# The observed churn proportion was 26.54%, representing
# approximately 27 churned customers for every 100 customers
# in the analyzed dataset.
# 
# The proportion of non-churned customers was 73.46%.
# 
# These findings support further investigation of customer
# segments associated with higher churn proportions.
# 
# Subsequent analyses should consider:
# 
# - Customer tenure.
# - Contract type.
# - Monthly charges.
# - Payment methods.
# - Internet access technology.
# - Additional subscribed services.
# - Technical support availability.
# - Demographic characteristics.
# 
# Identifying these associations may support the development
# of hypotheses for customer retention and segmentation
# strategies.
# 
# ## 4. Class imbalance
# 
# The target variable presents an imbalanced distribution,
# with a predominance of non-churned customers.
# 
# | Metric | Result |
# |---|---:|
# | Majority class | No |
# | Minority class | Yes |
# | Positive class | Yes |
# | Negative class | No |
# | Imbalance ratio | 2.7683:1 |
# | Class percentage-point gap | 46.9260 p.p. |
# 
# For every churned customer, there are approximately
# 2.77 non-churned customers in the analyzed dataset.
# 
# This characteristic should be considered during predictive
# model training, validation and evaluation.
# 
# ## 5. Initial performance baseline
# 
# An initial classification baseline was established by
# considering a strategy that assigns the majority class
# to every observation.
# 
# This strategy would produce the following results across
# the entire dataset.
# 
# | Metric | Result |
# |---|---:|
# | True negatives | 5,174 |
# | False positives | 0 |
# | False negatives | 1,869 |
# | True positives | 0 |
# | Accuracy | 73.4630% |
# | Positive class recall | 0.0000% |
# | Balanced Accuracy | 50.0000% |
# 
# Although this strategy would achieve an accuracy of
# 73.46%, it would fail to identify any churned customers.
# 
# This finding demonstrates the limitations of accuracy
# as a standalone evaluation metric for this classification
# problem.
# 
# This baseline serves an exploratory purpose.
# Formal model comparisons should use a baseline evaluated
# on the corresponding evaluation datasets.
# 
# ## 6. Implications for Machine Learning
# 
# The following practices should be considered during
# predictive modeling:
# 
# - Stratified dataset splitting, when appropriate.
# - Stratified cross-validation.
# - Baseline model evaluation.
# - Confusion matrix analysis.
# - Precision evaluation.
# - Recall evaluation.
# - F1-Score evaluation.
# - ROC-AUC evaluation.
# - PR-AUC evaluation.
# - Probability calibration assessment.
# - Class weight investigation.
# - Resampling technique evaluation.
# - Classification threshold adjustment.
# - Data leakage prevention.
# 
# Any class balancing techniques should be applied exclusively
# to training data while respecting validation splits.
# 
# The need for these techniques will be determined through
# experimental model comparisons.
# 
# ## 7. Business impact of classification errors
# 
# ### False negative — FN
# 
# Occurs when a churned customer is classified as a
# non-churned customer.
# 
# This error may represent a missed opportunity for
# preventive retention actions.
# 
# ### False positive — FP
# 
# Occurs when a non-churned customer is classified
# as a churned customer.
# 
# This error may generate unnecessary costs associated
# with retention campaigns, customer service and
# incentive offers.
# 
# Model selection and classification threshold decisions
# should consider the trade-off between these costs
# and business objectives.
# 
# ## 8. Analytical limitations
# 
# The reported percentages represent the distribution
# observed in the analyzed dataset.
# 
# The absence of a complete historical series of customer
# base movements limits the assessment of churn trends
# over time.
# 
# The current findings do not establish causal relationships,
# identify individual customers at risk or represent the
# performance of a trained predictive model.
# 
# ---


# CELL ********************

# ============================================================
# 10. Análise univariada das variáveis numéricas
# 10. Univariate analysis of numerical variables
# ============================================================

# ------------------------------------------------------------
# 1. Validar os pré-requisitos
# 1. Validate prerequisites
# ------------------------------------------------------------

numerical_univariate_completed = False

if not globals().get("analytical_dataframe_ready", False):
    raise RuntimeError(
        "DataFrame analítico não preparado / "
        "Analytical DataFrame not ready"
    )

if not globals().get("descriptive_statistics_completed", False):
    raise RuntimeError(
        "Estatística descritiva não concluída / "
        "Descriptive statistics not completed"
    )

if not globals().get("target_distribution_completed", False):
    raise RuntimeError(
        "Distribuição da variável alvo não concluída / "
        "Target distribution not completed"
    )

# ------------------------------------------------------------
# 2. Configurar as variáveis analisadas
# 2. Configure the analyzed variables
# ------------------------------------------------------------

numerical_plot_config = {

    "tenure": {
        "title_pt": "Distribuição do tempo de permanência",
        "title_en": "Customer Tenure Distribution",
        "xlabel_pt": "Tempo de permanência (meses)",
        "xlabel_en": "Customer Tenure (Months)",
        "discrete": True,
        "kde": False,
        "bins": None
    },

    "monthly_charges": {
        "title_pt": "Distribuição das cobranças mensais",
        "title_en": "Monthly Charges Distribution",
        "xlabel_pt": "Cobrança mensal",
        "xlabel_en": "Monthly Charges",
        "discrete": False,
        "kde": True,
        "bins": 30
    },

    "total_charges": {
        "title_pt": "Distribuição das cobranças acumuladas",
        "title_en": "Total Charges Distribution",
        "xlabel_pt": "Cobrança acumulada",
        "xlabel_en": "Total Charges",
        "discrete": False,
        "kde": True,
        "bins": 35
    }
}

# ------------------------------------------------------------
# 3. Configurar a identidade visual
# 3. Configure visual identity
# ------------------------------------------------------------

distribution_colors = {

    "histogram": project_colors["primary"],

    "density": project_colors["secondary"],

    "mean": project_colors["negative"],

    "median": "#252525",

    "text": "#203040",

    "neutral": project_colors["neutral"],

    "background": project_colors["background"]
}

# ------------------------------------------------------------
# 4. Validar as configurações
# 4. Validate configurations
# ------------------------------------------------------------

if set(numerical_plot_config) != set(numerical_columns):

    raise ValueError(
        "Configuração de variáveis divergente / "
        "Variable configuration mismatch"
    )

# ------------------------------------------------------------
# 5. Selecionar as variáveis numéricas
# 5. Select numerical variables
# ------------------------------------------------------------

df_univariate = df_eda[numerical_columns].copy()

# ------------------------------------------------------------
# 6. Consolidar os indicadores estatísticos
# 6. Consolidate statistical indicators
# ------------------------------------------------------------

univariate_summary = (
    numerical_statistics[[
        "variable",
        "count",
        "missing",
        "mean",
        "median",
        "std",
        "min",
        "max",
        "skewness",
        "kurtosis",
        "cv_pct"
    ]]
    .copy()
)

# Calcular a diferença entre média e mediana
# Calculate the difference between mean and median

univariate_summary["mean_median_difference"] = (
    univariate_summary["mean"]
    - univariate_summary["median"]
)

# ------------------------------------------------------------
# 7. Classificar a assimetria
# 7. Classify skewness
# ------------------------------------------------------------

def classify_skewness(value):
    """
    PT-BR:
    Classificação exploratória da assimetria.
    Os limites são referências descritivas.

    EN:
    Exploratory skewness classification.
    Thresholds are descriptive guidelines.
    """

    if abs(value) < 0.5:
        return "Low"

    if abs(value) < 1.0:
        return "Moderate"

    return "High"


def identify_skewness_direction(value):
    """
    PT-BR:
    Identifica a direção da assimetria.

    EN:
    Identifies skewness direction.
    """

    if value > 0:
        return "Positive"

    if value < 0:
        return "Negative"

    return "Symmetric"


univariate_summary["skewness_level"] = (
    univariate_summary["skewness"]
    .apply(classify_skewness)
)

univariate_summary["skewness_direction"] = (
    univariate_summary["skewness"]
    .apply(identify_skewness_direction)
)

# ------------------------------------------------------------
# 8. Validar a consistência dos dados
# 8. Validate data consistency
# ------------------------------------------------------------

statistics_reference = (
    numerical_statistics
    .set_index("variable")
    .loc[numerical_columns]
)

univariate_validations = {

    "row_count":
        len(df_univariate) == expected_rows,

    "column_count":
        len(df_univariate.columns) == len(numerical_columns),

    "column_names":
        list(df_univariate.columns) == numerical_columns,

    "missing_values":
        df_univariate.isna().sum().sum() == 0,

    "finite_values":
        np.isfinite(
            df_univariate.to_numpy()
        ).all(),

    "numerical_types":
        all(
            pd.api.types.is_numeric_dtype(
                df_univariate[column_name]
            )
            for column_name in numerical_columns
        ),

    "non_negative_values":
        (df_univariate >= 0).all().all(),

    "mean_consistency":
        np.allclose(
            df_univariate.mean().to_numpy(),
            statistics_reference["mean"].to_numpy()
        ),

    "median_consistency":
        np.allclose(
            df_univariate.median().to_numpy(),
            statistics_reference["median"].to_numpy()
        ),

    "std_consistency":
        np.allclose(
            df_univariate.std(ddof=1).to_numpy(),
            statistics_reference["std"].to_numpy()
        ),

    "skewness_consistency":
        np.allclose(
            df_univariate.skew().to_numpy(),
            statistics_reference["skewness"].to_numpy()
        ),

    "kurtosis_consistency":
        np.allclose(
            df_univariate.kurt().to_numpy(),
            statistics_reference["kurtosis"].to_numpy()
        )
}

failed_univariate_validations = [

    rule_name

    for rule_name, result
    in univariate_validations.items()

    if not result

]

passed_univariate_validations = (
    len(univariate_validations)
    - len(failed_univariate_validations)
)

# ------------------------------------------------------------
# 9. Relatório de execução
# 9. Execution report
# ------------------------------------------------------------

print("=" * 70)
print("Análise univariada / Univariate analysis")
print("=" * 70)

print(
    f"Registros analisados / Analyzed rows: "
    f"{len(df_univariate)}"
)

print(
    f"Variáveis analisadas / Analyzed variables: "
    f"{len(numerical_columns)}"
)

print("-" * 70)

for _, row in univariate_summary.iterrows():

    print(
        f"Variável / Variable: "
        f"{row['variable']}"
    )

    print(
        f"  Média / Mean: "
        f"{row['mean']:.4f}"
    )

    print(
        f"  Mediana / Median: "
        f"{row['median']:.4f}"
    )

    print(
        f"  Diferença / Difference: "
        f"{row['mean_median_difference']:.4f}"
    )

    print(
        f"  Assimetria / Skewness: "
        f"{row['skewness']:.4f}"
    )

    print(
        f"  Direção / Direction: "
        f"{row['skewness_direction']}"
    )

    print(
        f"  Intensidade / Level: "
        f"{row['skewness_level']}"
    )

    print(
        f"  Coeficiente de variação / CV: "
        f"{row['cv_pct']:.2f}%"
    )

    print("-" * 70)

print(
    f"Validações realizadas / Total validations: "
    f"{len(univariate_validations)}"
)

print(
    f"Validações aprovadas / Passed validations: "
    f"{passed_univariate_validations}"
)

print(
    f"Validações reprovadas / Failed validations: "
    f"{len(failed_univariate_validations)}"
)

print(
    f"Regras reprovadas / Failed rules: "
    f"{failed_univariate_validations}"
)

# ------------------------------------------------------------
# 10. Controle de qualidade
# 10. Quality gate
# ------------------------------------------------------------

if failed_univariate_validations:

    raise ValueError(
        f"Falha na análise univariada / "
        f"Univariate analysis validation failed: "
        f"{failed_univariate_validations}"
    )

print("=" * 70)
print("Validação / Validation: SUCCESS")
print("=" * 70)

# ------------------------------------------------------------
# 11. Exibir resumo estatístico
# 11. Display statistical summary
# ------------------------------------------------------------

display(
    univariate_summary[[
        "variable",
        "mean",
        "median",
        "std",
        "skewness",
        "skewness_direction",
        "skewness_level",
        "cv_pct"
    ]].round(decimal_places)
)

# ------------------------------------------------------------
# 12. Criar função reutilizável de visualização
# 12. Create reusable visualization function
# ------------------------------------------------------------

def plot_numerical_distribution(
    dataframe,
    column_name,
    config,
    colors
):
    """
    PT-BR:
    Gera a distribuição de uma variável numérica,
    incluindo média, mediana e densidade quando aplicável.

    EN:
    Generates a numerical variable distribution,
    including mean, median and density when applicable.
    """

    # Selecionar a variável
    # Select the variable

    series = dataframe[column_name].dropna()

    # Calcular indicadores
    # Calculate indicators

    mean_value = series.mean()

    median_value = series.median()

    skewness_value = series.skew()

    std_value = series.std(ddof=1)

    # Criar a figura
    # Create the figure

    fig, ax = plt.subplots(
        figsize=(12, 6.5)
    )

    fig.patch.set_facecolor(
        colors["background"]
    )

    fig.subplots_adjust(
        left=0.10,
        right=0.96,
        top=0.78,
        bottom=0.25
    )

    # --------------------------------------------------------
    # Distribuição de variáveis discretas
    # Discrete variable distribution
    # --------------------------------------------------------

    if config["discrete"]:

        frequency = (
            series
            .value_counts()
            .sort_index()
        )

        ax.bar(
            frequency.index,
            frequency.values,
            width=0.85,
            color=colors["histogram"],
            alpha=0.85,
            edgecolor="white",
            linewidth=0.4,
            label="Frequência | Frequency"
        )

        ax.set_xticks(
            np.arange(
                0,
                int(series.max()) + 1,
                6
            )
        )

        ax.set_xlim(
            series.min() - 1,
            series.max() + 1
        )

    # --------------------------------------------------------
    # Distribuição de variáveis contínuas
    # Continuous variable distribution
    # --------------------------------------------------------

    else:

        # Construir histograma
        # Build histogram

        counts, bin_edges, patches = ax.hist(
            series,
            bins=config["bins"],
            color=colors["histogram"],
            alpha=0.80,
            edgecolor="white",
            linewidth=0.8,
            label="Frequência | Frequency"
        )

        # Calcular densidade estimada
        # Calculate estimated density

        if config["kde"] and series.nunique() > 1:

            kde = stats.gaussian_kde(
                series.to_numpy(dtype=float),
                bw_method="scott"
            )

            x_values = np.linspace(
                series.min(),
                series.max(),
                500
            )

            # Ajustar a densidade à escala do histograma
            # Scale density to histogram frequencies

            bin_width = bin_edges[1] - bin_edges[0]

            density_values = (
                kde(x_values)
                * len(series)
                * bin_width
            )

            ax.plot(
                x_values,
                density_values,
                color=colors["density"],
                linewidth=2.5,
                label="Densidade | KDE"
            )

    # --------------------------------------------------------
    # Inserir linha da média
    # Add mean line
    # --------------------------------------------------------

    ax.axvline(
        mean_value,
        color=colors["mean"],
        linestyle="--",
        linewidth=2.2,
        label=f"Média | Mean: {mean_value:,.2f}"
    )

    # --------------------------------------------------------
    # Inserir linha da mediana
    # Add median line
    # --------------------------------------------------------

    ax.axvline(
        median_value,
        color=colors["median"],
        linestyle=":",
        linewidth=2.4,
        label=f"Mediana | Median: {median_value:,.2f}"
    )

    # --------------------------------------------------------
    # Configurar título principal
    # Configure main title
    # --------------------------------------------------------

    fig.suptitle(
        f"{config['title_pt']} | {config['title_en']}",
        fontsize=15,
        fontweight="bold",
        color=colors["text"],
        y=0.95
    )

    # --------------------------------------------------------
    # Inserir resumo estatístico
    # Add statistical summary
    # --------------------------------------------------------

    fig.text(
        0.5,
        0.855,
        (
            f"N = {len(series):,}     |     "
            f"Desvio padrão / Std = {std_value:,.2f}     |     "
            f"Assimetria / Skewness = {skewness_value:.4f}"
        ),
        ha="center",
        va="center",
        fontsize=10,
        color=colors["neutral"]
    )

    # --------------------------------------------------------
    # Configurar os eixos
    # Configure axes
    # --------------------------------------------------------

    ax.set_xlabel(
        f"{config['xlabel_pt']} | {config['xlabel_en']}",
        fontsize=11,
        labelpad=10
    )

    ax.set_ylabel(
        "Clientes | Customers",
        fontsize=11,
        labelpad=10
    )

    ax.tick_params(
        axis="both",
        labelsize=10
    )

    # --------------------------------------------------------
    # Configurar linhas de referência
    # Configure gridlines
    # --------------------------------------------------------

    ax.grid(
        axis="y",
        linestyle="--",
        alpha=0.35
    )

    ax.grid(
        axis="x",
        visible=False
    )

    ax.set_axisbelow(True)

    # Remover bordas superiores e laterais
    # Remove top and right borders

    sns.despine(ax=ax)

    # --------------------------------------------------------
    # Configurar legenda
    # Configure legend
    # --------------------------------------------------------

    handles, labels = ax.get_legend_handles_labels()

    fig.legend(
        handles=handles,
        labels=labels,
        loc="lower center",
        bbox_to_anchor=(0.5, 0.075),
        ncol=len(handles),
        frameon=False,
        fontsize=9,
        columnspacing=2,
        handlelength=2.5
    )

    # --------------------------------------------------------
    # Inserir fonte dos dados
    # Add data source
    # --------------------------------------------------------

    fig.text(
        0.5,
        0.035,
        "Fonte | Source: IBM Telco Customer Churn "
        "• Microsoft Fabric • silver.customers",
        ha="center",
        va="center",
        fontsize=9,
        color=colors["neutral"]
    )

    # Exibir e encerrar figura
    # Display and close figure

    plt.show()

    plt.close(fig)

# ------------------------------------------------------------
# 13. Gerar as visualizações
# 13. Generate visualizations
# ------------------------------------------------------------

generated_numerical_charts = []

for column_name in numerical_columns:

    print()
    print("=" * 70)

    print(
        f"Distribuição / Distribution: "
        f"{column_name}"
    )

    print("=" * 70)

    plot_numerical_distribution(
        dataframe=df_univariate,
        column_name=column_name,
        config=numerical_plot_config[column_name],
        colors=distribution_colors
    )

    generated_numerical_charts.append(
        column_name
    )

# ------------------------------------------------------------
# 14. Validar a geração dos gráficos
# 14. Validate chart generation
# ------------------------------------------------------------

if generated_numerical_charts != numerical_columns:

    raise RuntimeError(
        "Falha na geração dos gráficos / "
        "Chart generation failed"
    )

# ------------------------------------------------------------
# 15. Registrar a conclusão da análise
# 15. Record analysis completion
# ------------------------------------------------------------

numerical_univariate_completed = True

print("=" * 70)
print("Análise univariada concluída / Univariate analysis completed")
print("=" * 70)

print(
    f"Variáveis analisadas / Analyzed variables: "
    f"{len(numerical_columns)}"
)

print(
    f"Gráficos gerados / Generated charts: "
    f"{len(generated_numerical_charts)}"
)

print(
    f"Validações aprovadas / Passed validations: "
    f"{passed_univariate_validations}"
)

print(
    f"Análise concluída / Analysis completed: "
    f"{numerical_univariate_completed}"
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
# # PT-BR | Interpretação das distribuições numéricas
# 
# ## 1. Objetivo
# 
# Investigar individualmente o comportamento das variáveis
# numéricas, identificando padrões de concentração, dispersão,
# assimetria e características relevantes para as próximas
# etapas da análise exploratória e modelagem preditiva.
# 
# A análise contemplou 7.043 clientes e três variáveis numéricas.
# 
# Foram utilizadas distribuições de frequência, histogramas,
# estimativas de densidade por kernel (KDE), média e mediana.
# 
# Todas as 12 validações de consistência foram aprovadas.
# 
# ## 2. Resumo das distribuições
# 
# | Indicador | Tenure | Monthly Charges | Total Charges |
# |---|---:|---:|---:|
# | Média | 32,37 | 64,76 | 2.279,73 |
# | Mediana | 29,00 | 70,35 | 1.394,55 |
# | Diferença entre média e mediana | 3,37 | -5,59 | 885,18 |
# | Desvio padrão | 24,56 | 30,09 | 2.266,79 |
# | Assimetria | 0,2395 | -0,2205 | 0,9632 |
# | Coeficiente de variação | 75,87% | 46,46% | 99,43% |
# | Direção da assimetria | Positiva | Negativa | Positiva |
# | Intensidade da assimetria | Baixa | Baixa | Moderada |
# 
# A classificação da intensidade da assimetria utiliza
# limites exploratórios definidos para este projeto.
# 
# ## 3. Tempo de permanência — Tenure
# 
# A distribuição do tempo de permanência apresentou
# concentrações próximas aos extremos do intervalo observado,
# com destaque para os clientes com um mês e 72 meses
# de relacionamento.
# 
# O primeiro mês apresentou a maior frequência individual,
# com 613 clientes, representando aproximadamente 8,70%
# da base analisada.
# 
# A região intermediária apresentou frequências relativamente
# mais estáveis quando comparada aos extremos.
# 
# Embora a variável apresente baixa assimetria positiva,
# sua distribuição possui características visuais distantes
# do formato de uma distribuição normal.
# 
# ### Interpretação de negócio
# 
# Os resultados sugerem a existência de diferentes estágios
# de relacionamento entre os clientes e a empresa.
# 
# A concentração nos primeiros meses justifica investigar
# a associação entre permanência e cancelamento.
# 
# A concentração próxima aos 72 meses também poderá estar
# relacionada ao limite de observação do conjunto de dados.
# 
# ### Investigações futuras
# 
# - Taxa de churn por faixa de permanência.
# - Associação entre permanência e tipo de contrato.
# - Características dos clientes recentes.
# - Características dos clientes de longo prazo.
# - Possíveis relações não lineares com a variável alvo.
# 
# ## 4. Cobranças mensais — Monthly Charges
# 
# A distribuição das cobranças mensais apresentou uma
# concentração expressiva de valores próximos de 20 e
# outras regiões de concentração ao longo da distribuição.
# 
# Também foi observada uma concentração mais ampla de
# mensalidades entre aproximadamente 70 e 100.
# 
# A média de 64,76 ficou abaixo da mediana de 70,35,
# com assimetria negativa de -0,2205.
# 
# O histograma e a curva de densidade sugerem a presença
# de múltiplas regiões de concentração.
# 
# ### Interpretação de negócio
# 
# O comportamento observado pode estar associado à
# heterogeneidade dos planos e serviços contratados.
# 
# As diferenças de mensalidade podem refletir características
# relacionadas à tecnologia de acesso, telefonia, serviços
# adicionais e condições contratuais.
# 
# Essas hipóteses deverão ser verificadas por meio de
# análises bivariadas e multivariadas.
# 
# ### Investigações futuras
# 
# - Mensalidade por tipo de serviço de internet.
# - Mensalidade por tipo de contrato.
# - Mensalidade por quantidade de serviços contratados.
# - Associação entre mensalidade e churn.
# - Identificação de segmentos de consumo.
# 
# ## 5. Cobranças acumuladas — Total Charges
# 
# A distribuição das cobranças acumuladas apresentou
# maior concentração nos valores inferiores e uma
# cauda prolongada à direita.
# 
# A média de 2.279,73 foi superior à mediana de 1.394,55,
# com diferença de 885,18.
# 
# A variável apresentou assimetria positiva de 0,9632
# e coeficiente de variação de 99,43%, representando
# a maior dispersão relativa entre as variáveis analisadas.
# 
# ### Interpretação de negócio
# 
# O comportamento observado pode estar associado às
# diferenças no tempo de permanência e no histórico
# de cobranças dos clientes.
# 
# A relação entre cobrança acumulada, cobrança mensal
# e permanência deverá ser investigada para identificar
# possíveis associações e redundâncias de informação.
# 
# Os 11 valores iguais a zero decorrentes da regra
# de imputação BR-001 permanecem preservados na análise.
# 
# ### Investigações futuras
# 
# - Correlação com o tempo de permanência.
# - Correlação com a cobrança mensal.
# - Associação entre cobrança acumulada e churn.
# - Investigação de valores extremos.
# - Avaliação de possíveis transformações matemáticas.
# - Avaliação de multicolinearidade.
# 
# ## 6. Implicações para modelagem preditiva
# 
# Os resultados da análise univariada indicam oportunidades
# para investigar as seguintes estratégias:
# 
# - Engenharia de atributos por faixas de permanência.
# - Segmentação por faixas de mensalidade.
# - Construção de atributos derivados dos serviços contratados.
# - Avaliação de relações não lineares.
# - Escalonamento de variáveis numéricas.
# - Avaliação de transformações logarítmicas.
# - Investigação de redundância entre atributos.
# 
# A aplicação dessas estratégias dependerá da abordagem
# de modelagem adotada e da avaliação experimental
# dos resultados.
# 
# Nenhuma transformação adicional foi aplicada às
# variáveis numéricas durante esta etapa.
# 
# ## 7. Considerações metodológicas
# 
# A análise univariada permitiu identificar características
# das distribuições que não seriam completamente representadas
# apenas pelas medidas de tendência central e dispersão.
# 
# As curvas de densidade possuem finalidade exploratória
# e podem apresentar diferentes formatos conforme os
# parâmetros de suavização utilizados.
# 
# Os padrões observados não estabelecem relações causais
# e não permitem determinar isoladamente a influência
# das variáveis sobre o cancelamento.
# 
# As hipóteses levantadas serão investigadas nas próximas
# etapas da análise exploratória.
# 
# ---
# 
# # EN | Numerical distribution interpretation
# 
# ## 1. Objective
# 
# Investigate the individual behavior of numerical variables,
# identifying concentration patterns, dispersion, skewness
# and characteristics relevant to subsequent exploratory
# analysis and predictive modeling.
# 
# The analysis covered 7,043 customers and three
# numerical variables.
# 
# Frequency distributions, histograms, kernel density
# estimation (KDE), mean and median were used.
# 
# All 12 consistency checks were passed.
# 
# ## 2. Distribution summary
# 
# | Metric | Tenure | Monthly Charges | Total Charges |
# |---|---:|---:|---:|
# | Mean | 32.37 | 64.76 | 2,279.73 |
# | Median | 29.00 | 70.35 | 1,394.55 |
# | Mean-median difference | 3.37 | -5.59 | 885.18 |
# | Standard deviation | 24.56 | 30.09 | 2,266.79 |
# | Skewness | 0.2395 | -0.2205 | 0.9632 |
# | Coefficient of variation | 75.87% | 46.46% | 99.43% |
# | Skewness direction | Positive | Negative | Positive |
# | Skewness level | Low | Low | Moderate |
# 
# The skewness intensity classification uses exploratory
# thresholds defined for this project.
# 
# ## 3. Customer tenure
# 
# The customer tenure distribution showed concentrations
# near both ends of the observed range, particularly
# among customers with one month and 72 months of tenure.
# 
# One month represented the highest individual frequency,
# with 613 customers, accounting for approximately 8.70%
# of the analyzed dataset.
# 
# The intermediate range showed relatively more stable
# frequencies compared with the extremes.
# 
# Despite its low positive skewness, the variable displays
# a distribution shape that differs substantially from
# a normal distribution.
# 
# ### Business interpretation
# 
# The findings suggest different stages of customer
# relationships with the company.
# 
# The concentration in the first months supports further
# investigation of the association between tenure and churn.
# 
# The concentration near 72 months may also be related
# to the observation limit of the dataset.
# 
# ### Further investigations
# 
# - Churn rate by tenure group.
# - Association between tenure and contract type.
# - Characteristics of recently acquired customers.
# - Characteristics of long-term customers.
# - Potential nonlinear relationships with the target variable.
# 
# ## 4. Monthly charges
# 
# The monthly charges distribution showed a substantial
# concentration of values near 20 and additional regions
# of concentration throughout the distribution.
# 
# A broader concentration of monthly charges between
# approximately 70 and 100 was also observed.
# 
# The mean of 64.76 was lower than the median of 70.35,
# with negative skewness of -0.2205.
# 
# The histogram and density curve suggest multiple
# regions of concentration.
# 
# ### Business interpretation
# 
# The observed behavior may be associated with the
# heterogeneity of subscribed plans and services.
# 
# Differences in monthly charges may reflect characteristics
# related to access technology, phone services, additional
# services and contractual conditions.
# 
# These hypotheses should be investigated through
# bivariate and multivariate analyses.
# 
# ### Further investigations
# 
# - Monthly charges by internet service type.
# - Monthly charges by contract type.
# - Monthly charges by number of subscribed services.
# - Association between monthly charges and churn.
# - Identification of consumption segments.
# 
# ## 5. Total charges
# 
# The total charges distribution showed a higher
# concentration of lower values and an extended
# right tail.
# 
# The mean of 2,279.73 exceeded the median of 1,394.55
# by 885.18.
# 
# The variable presented positive skewness of 0.9632
# and a coefficient of variation of 99.43%, representing
# the highest relative dispersion among the analyzed
# variables.
# 
# ### Business interpretation
# 
# The observed behavior may be associated with differences
# in customer tenure and billing history.
# 
# The relationship among total charges, monthly charges
# and tenure should be investigated to identify potential
# associations and information redundancy.
# 
# The 11 zero values resulting from imputation rule
# BR-001 were preserved in the analysis.
# 
# ### Further investigations
# 
# - Correlation with customer tenure.
# - Correlation with monthly charges.
# - Association between total charges and churn.
# - Investigation of extreme values.
# - Assessment of potential mathematical transformations.
# - Multicollinearity assessment.
# 
# ## 6. Implications for predictive modeling
# 
# The univariate analysis identified opportunities to
# investigate the following strategies:
# 
# - Tenure-based feature engineering.
# - Monthly charge segmentation.
# - Feature engineering based on subscribed services.
# - Evaluation of nonlinear relationships.
# - Numerical feature scaling.
# - Evaluation of logarithmic transformations.
# - Investigation of feature redundancy.
# 
# The application of these strategies will depend on
# the selected modeling approach and experimental
# performance evaluation.
# 
# No additional transformations were applied to the
# numerical variables during this stage.
# 
# ## 7. Methodological considerations
# 
# Univariate analysis revealed distribution characteristics
# that could not be fully represented by central tendency
# and dispersion measures alone.
# 
# Density curves serve an exploratory purpose and may
# change according to the selected smoothing parameters.
# 
# The observed patterns do not establish causal relationships
# or independently determine the influence of these variables
# on customer churn.
# 
# The proposed hypotheses will be investigated during
# subsequent exploratory analysis stages.
# 
# ---


# CELL ********************

# ======================================================================
# 12. Investigação de outliers
# 12. Outlier investigation
# ======================================================================

# ----------------------------------------------------------------------
# 1. Validar os pré-requisitos
# 1. Validate prerequisites
# ----------------------------------------------------------------------

outlier_analysis_completed = False

required_objects = [
    "df_eda",
    "numerical_columns",
    "numerical_statistics",
    "business_key",
    "iqr_multiplier",
    "project_colors",
    "expected_rows",
    "decimal_places"
]

missing_objects = [
    name for name in required_objects
    if name not in globals()
]

if missing_objects:
    raise RuntimeError(
        f"Objetos ausentes / Missing objects: {missing_objects}"
    )

if not globals().get("numerical_univariate_completed", False):
    raise RuntimeError(
        "Análise univariada não concluída / "
        "Univariate analysis not completed"
    )

if not np.isfinite(iqr_multiplier) or iqr_multiplier <= 0:
    raise ValueError(
        "Multiplicador IQR inválido / Invalid IQR multiplier"
    )

# ----------------------------------------------------------------------
# 2. Preparar os dados
# 2. Prepare the data
# ----------------------------------------------------------------------

df_outlier_analysis = df_eda[
    [business_key] + numerical_columns
].copy(deep=True)

outlier_original_snapshot = df_eda.copy(deep=True)

outlier_reference = (
    numerical_statistics
    .set_index("variable")
    .loc[numerical_columns]
    .copy()
)

outlier_results = []

outlier_flags = pd.DataFrame(
    index=df_outlier_analysis.index
)

outlier_details_list = []

# ----------------------------------------------------------------------
# 3. Calcular os limites pelo método de Tukey
# 3. Calculate Tukey fences
# ----------------------------------------------------------------------

for column in numerical_columns:

    series = df_outlier_analysis[column]

    if not pd.api.types.is_numeric_dtype(series):
        raise TypeError(
            f"Variável não numérica / Non-numeric variable: {column}"
        )

    if not np.isfinite(series.to_numpy()).all():
        raise ValueError(
            f"Valores não finitos / Non-finite values: {column}"
        )

    # Quartis e intervalo interquartil
    # Quartiles and interquartile range

    q1 = float(series.quantile(0.25))
    median = float(series.quantile(0.50))
    q3 = float(series.quantile(0.75))

    iqr = q3 - q1

    # Limites estatísticos
    # Statistical fences

    lower_bound = q1 - iqr_multiplier * iqr
    upper_bound = q3 + iqr_multiplier * iqr

    # Identificar valores potencialmente atípicos
    # Identify potential outliers

    lower_mask = series < lower_bound
    upper_mask = series > upper_bound

    outlier_mask = lower_mask | upper_mask

    inlier_mask = ~outlier_mask

    # Frequências absolutas
    # Absolute frequencies

    lower_count = int(lower_mask.sum())
    upper_count = int(upper_mask.sum())

    outlier_count = int(outlier_mask.sum())
    inlier_count = int(inlier_mask.sum())

    total_count = int(series.size)

    # Frequências relativas
    # Relative frequencies

    outlier_percentage = (
        outlier_count / total_count
    ) * 100

    inlier_percentage = (
        inlier_count / total_count
    ) * 100

    # Extremidades observadas dos bigodes
    # Observed whisker endpoints

    lower_whisker = float(series[inlier_mask].min())
    upper_whisker = float(series[inlier_mask].max())

    # Registrar indicadores por variável
    # Store metrics by variable

    outlier_results.append({
        "variable": column,
        "count": total_count,
        "min": float(series.min()),
        "q1": q1,
        "median": median,
        "q3": q3,
        "max": float(series.max()),
        "iqr": iqr,
        "iqr_multiplier": iqr_multiplier,
        "lower_bound": lower_bound,
        "upper_bound": upper_bound,
        "lower_whisker": lower_whisker,
        "upper_whisker": upper_whisker,
        "lower_outliers": lower_count,
        "upper_outliers": upper_count,
        "total_outliers": outlier_count,
        "outlier_pct": outlier_percentage,
        "inliers": inlier_count,
        "inlier_pct": inlier_percentage
    })

    # Preservar as marcações individualizadas
    # Preserve individual outlier flags

    outlier_flags[column] = outlier_mask

    # Registrar detalhes dos potenciais outliers
    # Store potential outlier details

    if outlier_count > 0:

        details = df_outlier_analysis.loc[
            outlier_mask,
            [business_key, column]
        ].copy()

        details = details.rename(
            columns={column: "observed_value"}
        )

        details["variable"] = column

        details["outlier_type"] = np.where(
            details["observed_value"] < lower_bound,
            "Lower",
            "Upper"
        )

        details["lower_bound"] = lower_bound
        details["upper_bound"] = upper_bound

        outlier_details_list.append(details)

# ----------------------------------------------------------------------
# 4. Consolidar os resultados
# 4. Consolidate results
# ----------------------------------------------------------------------

outlier_summary = pd.DataFrame(outlier_results)

outlier_summary_indexed = (
    outlier_summary
    .set_index("variable")
    .loc[numerical_columns]
)

outlier_details_columns = [
    business_key,
    "variable",
    "observed_value",
    "outlier_type",
    "lower_bound",
    "upper_bound"
]

if outlier_details_list:

    outlier_details = pd.concat(
        outlier_details_list,
        ignore_index=True
    )[outlier_details_columns]

else:

    outlier_details = pd.DataFrame(
        columns=outlier_details_columns
    )

# ----------------------------------------------------------------------
# 5. Calcular os indicadores consolidados
# 5. Calculate consolidated metrics
# ----------------------------------------------------------------------

total_outlier_occurrences = int(
    outlier_summary["total_outliers"].sum()
)

customers_with_outliers = int(
    outlier_flags.any(axis=1).sum()
)

customers_without_outliers = int(
    (~outlier_flags.any(axis=1)).sum()
)

customers_with_multiple_outliers = int(
    (outlier_flags.sum(axis=1) > 1).sum()
)

customers_with_outliers_pct = (
    customers_with_outliers / len(df_outlier_analysis)
) * 100

variables_with_outliers = int(
    (outlier_summary["total_outliers"] > 0).sum()
)

# ----------------------------------------------------------------------
# 6. Validar a consistência dos resultados
# 6. Validate result consistency
# ----------------------------------------------------------------------

reference_tolerance = 0.5 * 10 ** (-decimal_places) + 1e-10

outlier_validations = {

    "expected_row_count": (
        len(df_outlier_analysis) == expected_rows
    ),

    "expected_variable_count": (
        len(outlier_summary) == len(numerical_columns)
    ),

    "unique_customer_ids": (
        df_outlier_analysis[business_key].is_unique
    ),

    "no_missing_values": (
        not df_outlier_analysis.isna().any().any()
    ),

    "valid_quartile_order": (
        (
            outlier_summary["q1"]
            <= outlier_summary["median"]
        )
        &
        (
            outlier_summary["median"]
            <= outlier_summary["q3"]
        )
    ).all(),

    "non_negative_iqr": (
        outlier_summary["iqr"] >= 0
    ).all(),

    "valid_statistical_fences": (
        outlier_summary["lower_bound"]
        <= outlier_summary["upper_bound"]
    ).all(),

    "q1_reconciliation": np.allclose(
        outlier_summary_indexed["q1"],
        outlier_reference["q1"],
        atol=reference_tolerance,
        rtol=0
    ),

    "q3_reconciliation": np.allclose(
        outlier_summary_indexed["q3"],
        outlier_reference["q3"],
        atol=reference_tolerance,
        rtol=0
    ),

    "iqr_reconciliation": np.allclose(
        outlier_summary_indexed["iqr"],
        outlier_reference["iqr"],
        atol=reference_tolerance,
        rtol=0
    ),

    "outlier_count_consistency": (
        (
            outlier_summary["lower_outliers"]
            + outlier_summary["upper_outliers"]
        )
        == outlier_summary["total_outliers"]
    ).all(),

    "record_count_consistency": (
        (
            outlier_summary["total_outliers"]
            + outlier_summary["inliers"]
        )
        == outlier_summary["count"]
    ).all(),

    "percentage_consistency": np.allclose(
        outlier_summary["outlier_pct"]
        + outlier_summary["inlier_pct"],
        100.0
    ),

    "valid_outlier_percentages": (
        outlier_summary["outlier_pct"]
        .between(0, 100)
        .all()
    ),

    "outlier_details_consistency": (
        len(outlier_details) == total_outlier_occurrences
    ),

    "outlier_flags_consistency": (
        int(outlier_flags.sum().sum())
        == total_outlier_occurrences
    ),

    "customer_count_consistency": (
        customers_with_outliers
        + customers_without_outliers
        == expected_rows
    ),

    "valid_whisker_positions": (
        (
            outlier_summary["lower_whisker"]
            >= outlier_summary["lower_bound"]
        )
        &
        (
            outlier_summary["upper_whisker"]
            <= outlier_summary["upper_bound"]
        )
    ).all(),

    "original_dataframe_preserved": (
        df_eda.equals(outlier_original_snapshot)
    )
}

failed_outlier_validations = [
    rule
    for rule, passed in outlier_validations.items()
    if not bool(passed)
]

total_outlier_validations = len(outlier_validations)

passed_outlier_validations = (
    total_outlier_validations
    - len(failed_outlier_validations)
)

if failed_outlier_validations:
    raise ValueError(
        "Falha nas validações / Validation failure: "
        f"{failed_outlier_validations}"
    )

# ----------------------------------------------------------------------
# 7. Apresentar o resumo estatístico
# 7. Display statistical summary
# ----------------------------------------------------------------------

print("=" * 70)
print("Investigação de outliers / Outlier investigation")
print("=" * 70)

print("Método / Method: Tukey")
print(f"Multiplicador IQR / IQR multiplier: {iqr_multiplier}")

print(
    f"Registros analisados / Analyzed rows: "
    f"{len(df_outlier_analysis)}"
)

print(
    f"Variáveis analisadas / Analyzed variables: "
    f"{len(numerical_columns)}"
)

for _, row in outlier_summary.iterrows():

    print("-" * 70)

    print(f"Variável / Variable: {row['variable']}")

    print(f"  Mínimo / Minimum: {row['min']:.4f}")
    print(f"  Q1: {row['q1']:.4f}")
    print(f"  Mediana / Median: {row['median']:.4f}")
    print(f"  Q3: {row['q3']:.4f}")
    print(f"  Máximo / Maximum: {row['max']:.4f}")
    print(f"  IQR: {row['iqr']:.4f}")

    print(
        f"  Limite inferior / Lower fence: "
        f"{row['lower_bound']:.4f}"
    )

    print(
        f"  Limite superior / Upper fence: "
        f"{row['upper_bound']:.4f}"
    )

    print(
        f"  Outliers inferiores / Lower outliers: "
        f"{int(row['lower_outliers'])}"
    )

    print(
        f"  Outliers superiores / Upper outliers: "
        f"{int(row['upper_outliers'])}"
    )

    print(
        f"  Total de outliers / Total outliers: "
        f"{int(row['total_outliers'])}"
    )

    print(
        f"  Percentual / Percentage: "
        f"{row['outlier_pct']:.4f}%"
    )

print("-" * 70)

print(
    f"Ocorrências de outliers / Outlier occurrences: "
    f"{total_outlier_occurrences}"
)

print(
    f"Clientes com outliers / Customers with outliers: "
    f"{customers_with_outliers}"
)

print(
    f"Clientes sem outliers / Customers without outliers: "
    f"{customers_without_outliers}"
)

print(
    f"Clientes com múltiplos outliers / "
    f"Customers with multiple outliers: "
    f"{customers_with_multiple_outliers}"
)

print(
    f"Percentual de clientes / Customer percentage: "
    f"{customers_with_outliers_pct:.4f}%"
)

print(
    f"Variáveis com outliers / Variables with outliers: "
    f"{variables_with_outliers}"
)

print("-" * 70)

print(
    f"Validações realizadas / Total validations: "
    f"{total_outlier_validations}"
)

print(
    f"Validações aprovadas / Passed validations: "
    f"{passed_outlier_validations}"
)

print(
    f"Validações reprovadas / Failed validations: "
    f"{len(failed_outlier_validations)}"
)

print(
    f"Regras reprovadas / Failed rules: "
    f"{failed_outlier_validations}"
)

print("=" * 70)
print("Validação / Validation: SUCCESS")
print("=" * 70)

# ----------------------------------------------------------------------
# 8. Exibir as tabelas analíticas
# 8. Display analytical tables
# ----------------------------------------------------------------------

outlier_bounds_report = outlier_summary[
    [
        "variable",
        "min",
        "q1",
        "median",
        "q3",
        "max",
        "iqr",
        "lower_bound",
        "upper_bound"
    ]
].round(decimal_places)

outlier_frequency_report = outlier_summary[
    [
        "variable",
        "count",
        "lower_outliers",
        "upper_outliers",
        "total_outliers",
        "outlier_pct",
        "inliers",
        "inlier_pct"
    ]
].round(decimal_places)

print("\n01. Limites estatísticos / Statistical fences")

display(outlier_bounds_report)

print("\n02. Frequência de outliers / Outlier frequency")

display(outlier_frequency_report)

if not outlier_details.empty:

    print("\n03. Detalhamento dos outliers / Outlier details")

    display(
        outlier_details
        .sort_values(["variable", "observed_value"])
        .head(20)
    )

else:

    print(
        "\nNenhum outlier identificado pelo método de Tukey."
    )

    print(
        "No outliers identified using Tukey's method."
    )

# ----------------------------------------------------------------------
# 9. Configurar as visualizações
# 9. Configure visualizations
# ----------------------------------------------------------------------

from matplotlib.lines import Line2D
from matplotlib.patches import Patch

outlier_plot_config = {

    "tenure": {
        "title_pt": "Tempo de permanência",
        "title_en": "Customer Tenure",
        "xlabel_pt": "Tempo de permanência (meses)",
        "xlabel_en": "Customer Tenure (Months)"
    },

    "monthly_charges": {
        "title_pt": "Cobranças mensais",
        "title_en": "Monthly Charges",
        "xlabel_pt": "Cobrança mensal",
        "xlabel_en": "Monthly Charges"
    },

    "total_charges": {
        "title_pt": "Cobranças acumuladas",
        "title_en": "Total Charges",
        "xlabel_pt": "Cobrança acumulada",
        "xlabel_en": "Total Charges"
    }
}

outlier_colors = {
    "box": project_colors["primary"],
    "mean": project_colors["negative"],
    "median": "#252525",
    "outlier": project_colors["negative"],
    "whisker": project_colors["primary"],
    "text": "#203040",
    "neutral": project_colors["neutral"],
    "background": project_colors["background"]
}

# ----------------------------------------------------------------------
# 10. Construir os boxplots individuais
# 10. Build individual boxplots
# ----------------------------------------------------------------------

outlier_charts_generated = 0

for column in numerical_columns:

    config = outlier_plot_config[column]

    series = df_outlier_analysis[column]

    metrics = outlier_summary_indexed.loc[column]

    mean_value = float(series.mean())
    median_value = float(series.median())

    fig, ax = plt.subplots(
        figsize=(12, 5.5)
    )

    fig.patch.set_facecolor(
        outlier_colors["background"]
    )

    ax.set_facecolor(
        outlier_colors["background"]
    )

    fig.subplots_adjust(
        left=0.07,
        right=0.96,
        top=0.72,
        bottom=0.32
    )

    # Construir o boxplot
    # Build the boxplot

    boxplot = ax.boxplot(
        series.to_numpy(),
        orientation="horizontal",
        whis=iqr_multiplier,
        widths=0.42,
        patch_artist=True,
        showmeans=True,
        showfliers=True,

        boxprops={
            "facecolor": outlier_colors["box"],
            "edgecolor": outlier_colors["box"],
            "alpha": 0.65,
            "linewidth": 1.6
        },

        medianprops={
            "color": outlier_colors["median"],
            "linewidth": 2.6
        },

        meanprops={
            "marker": "D",
            "markerfacecolor": outlier_colors["mean"],
            "markeredgecolor": "white",
            "markeredgewidth": 1.2,
            "markersize": 9
        },

        whiskerprops={
            "color": outlier_colors["whisker"],
            "linewidth": 1.8
        },

        capprops={
            "color": outlier_colors["whisker"],
            "linewidth": 1.8
        },

        flierprops={
            "marker": "o",
            "markerfacecolor": outlier_colors["outlier"],
            "markeredgecolor": outlier_colors["outlier"],
            "markersize": 5,
            "alpha": 0.65
        }
    )

    # Validar os outliers representados no gráfico
    # Validate outliers displayed in the chart

    plotted_outliers = sum(
        len(flier.get_xdata())
        for flier in boxplot["fliers"]
    )

    if plotted_outliers != int(metrics["total_outliers"]):

        plt.close(fig)

        raise ValueError(
            f"Divergência no boxplot / Boxplot mismatch: "
            f"{column}"
        )

    # Título principal
    # Main title

    fig.suptitle(
        f"Boxplot — {config['title_pt']} | "
        f"{config['title_en']}",
        fontsize=15,
        fontweight="bold",
        color=outlier_colors["text"],
        y=0.95
    )

    # Subtítulo estatístico
    # Statistical subtitle

    fig.text(
        0.5,
        0.825,
        (
            f"N = {int(metrics['count']):,}"
            f"     |     Q1 = {metrics['q1']:,.2f}"
            f"     |     Q3 = {metrics['q3']:,.2f}"
            f"     |     IQR = {metrics['iqr']:,.2f}"
            f"     |     Outliers = "
            f"{int(metrics['total_outliers']):,} "
            f"({metrics['outlier_pct']:.2f}%)"
        ),
        ha="center",
        va="center",
        fontsize=10,
        color=outlier_colors["neutral"]
    )

    # Configurar os eixos
    # Configure axes

    ax.set_xlabel(
        f"{config['xlabel_pt']} | {config['xlabel_en']}",
        fontsize=11,
        labelpad=12
    )

    ax.set_yticks([])

    ax.set_ylim(0.55, 1.45)

    ax.margins(x=0.06)

    ax.grid(
        axis="x",
        linestyle="--",
        linewidth=0.7,
        alpha=0.35
    )

    ax.grid(
        axis="y",
        visible=False
    )

    ax.set_axisbelow(True)

    sns.despine(
        ax=ax,
        left=True,
        top=True,
        right=True
    )

    # Construir a legenda
    # Build the legend

    legend_elements = [

        Patch(
            facecolor=outlier_colors["box"],
            alpha=0.65,
            label="Intervalo interquartil | IQR"
        ),

        Line2D(
            [0],
            [0],
            color=outlier_colors["median"],
            linewidth=2.6,
            label=(
                f"Mediana | Median: "
                f"{median_value:,.2f}"
            )
        ),

        Line2D(
            [0],
            [0],
            marker="D",
            linestyle="None",
            markerfacecolor=outlier_colors["mean"],
            markeredgecolor="white",
            markersize=9,
            label=(
                f"Média | Mean: "
                f"{mean_value:,.2f}"
            )
        )
    ]

    if plotted_outliers > 0:

        legend_elements.append(
            Line2D(
                [0],
                [0],
                marker="o",
                linestyle="None",
                color=outlier_colors["outlier"],
                markersize=6,
                label="Outliers"
            )
        )

    fig.legend(
        handles=legend_elements,
        loc="lower center",
        bbox_to_anchor=(0.5, 0.105),
        ncol=len(legend_elements),
        frameon=False,
        fontsize=9,
        columnspacing=2.0
    )

    # Rodapé e identificação da fonte
    # Footer and source identification

    fig.text(
        0.5,
        0.045,
        (
            "Fonte | Source: IBM Telco Customer Churn "
            "• Microsoft Fabric • silver.customers"
        ),
        ha="center",
        va="center",
        fontsize=9,
        color=outlier_colors["neutral"]
    )

    plt.show()

    plt.close(fig)

    outlier_charts_generated += 1

# ----------------------------------------------------------------------
# 11. Validar a conclusão da análise
# 11. Validate analysis completion
# ----------------------------------------------------------------------

if outlier_charts_generated != len(numerical_columns):

    raise RuntimeError(
        "Quantidade incorreta de gráficos / "
        "Incorrect number of charts"
    )

if not df_eda.equals(outlier_original_snapshot):

    raise RuntimeError(
        "DataFrame original alterado / "
        "Original DataFrame modified"
    )

outlier_analysis_completed = True

print("=" * 70)
print("Investigação de outliers concluída / Outlier analysis completed")
print("=" * 70)

print(
    f"Variáveis analisadas / Analyzed variables: "
    f"{len(numerical_columns)}"
)

print(
    f"Gráficos gerados / Generated charts: "
    f"{outlier_charts_generated}"
)

print(
    f"Validações aprovadas / Passed validations: "
    f"{passed_outlier_validations}"
)

print(
    f"Ocorrências de outliers / Outlier occurrences: "
    f"{total_outlier_occurrences}"
)

print(
    f"Clientes afetados / Affected customers: "
    f"{customers_with_outliers}"
)

print(
    f"DataFrame preservado / DataFrame preserved: "
    f"{df_eda.equals(outlier_original_snapshot)}"
)

print(
    f"Análise concluída / Analysis completed: "
    f"{outlier_analysis_completed}"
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
# # PT-BR | Investigação e interpretação de outliers
# 
# ## 1. Objetivo
# 
# Identificar observações potencialmente atípicas nas variáveis numéricas, avaliar a necessidade de tratamento adicional e documentar as implicações para as etapas posteriores de análise e modelagem preditiva.
# 
# A investigação contemplou 7.043 clientes distintos provenientes da tabela `silver.customers`.
# 
# ## 2. Metodologia
# 
# Foi utilizado o método de Tukey, baseado no intervalo interquartil (IQR), com multiplicador de 1,5.
# 
# | Medida | Definição |
# |---|---|
# | Q1 | Primeiro quartil — Percentil 25 |
# | Q2 | Mediana — Percentil 50 |
# | Q3 | Terceiro quartil — Percentil 75 |
# | IQR | Q3 − Q1 |
# | Limite inferior | Q1 − 1,5 × IQR |
# | Limite superior | Q3 + 1,5 × IQR |
# 
# Foram classificadas como potenciais outliers as observações estritamente inferiores ao limite inferior ou superiores ao limite superior.
# 
# O método foi selecionado por sua resistência à influência de valores extremos e por dispensar a suposição de distribuição normal.
# 
# ## 3. Resultados estatísticos
# 
# | Indicador | Tenure | Monthly Charges | Total Charges |
# |---|---:|---:|---:|
# | Registros | 7.043 | 7.043 | 7.043 |
# | Mínimo | 0,00 | 18,25 | 0,00 |
# | Primeiro quartil | 9,00 | 35,50 | 398,55 |
# | Mediana | 29,00 | 70,35 | 1.394,55 |
# | Terceiro quartil | 55,00 | 89,85 | 3.786,60 |
# | Máximo | 72,00 | 118,75 | 8.684,80 |
# | IQR | 46,00 | 54,35 | 3.388,05 |
# | Limite inferior | -60,000 | -46,025 | -4.683,525 |
# | Limite superior | 124,000 | 171,375 | 8.868,675 |
# | Outliers inferiores | 0 | 0 | 0 |
# | Outliers superiores | 0 | 0 | 0 |
# | Total de outliers | 0 | 0 | 0 |
# | Percentual de outliers | 0,00% | 0,00% | 0,00% |
# 
# ## 4. Interpretação das variáveis
# 
# ### 4.1. Tempo de permanência — Tenure
# 
# O tempo de permanência apresentou valores entre 0 e 72 meses, com mediana de 29 meses.
# 
# Os 50% centrais das observações estão compreendidos entre 9 e 55 meses, correspondendo a um intervalo interquartil de 46 meses.
# 
# A amplitude observada evidencia a presença de clientes em diferentes estágios de relacionamento com a empresa.
# 
# Nenhuma observação ultrapassou os limites definidos pelo método de Tukey.
# 
# A diversidade no tempo de permanência justifica investigações posteriores sobre sua associação com o cancelamento de clientes.
# 
# ### 4.2. Cobranças mensais — Monthly Charges
# 
# As cobranças mensais apresentaram valores entre 18,25 e 118,75, com mediana de 70,35.
# 
# Os 50% centrais das observações estão compreendidos entre 35,50 e 89,85.
# 
# A diferença entre a média de 64,76 e a mediana de 70,35 é compatível com a leve assimetria negativa identificada anteriormente.
# 
# A variabilidade observada poderá ser investigada considerando os serviços contratados, os tipos de contrato e os perfis dos clientes.
# 
# Nenhum valor foi classificado como potencial outlier pelo critério adotado.
# 
# ### 4.3. Cobranças acumuladas — Total Charges
# 
# As cobranças acumuladas apresentaram valores entre 0,00 e 8.684,80, com mediana de 1.394,55.
# 
# Os 50% centrais das observações estão compreendidos entre 398,55 e 3.786,60.
# 
# A variável apresentou características relevantes para a análise.
# 
# - Média de 2.279,73.
# - Mediana de 1.394,55.
# - Desvio padrão de 2.266,79.
# - Coeficiente de variação de 99,43%.
# - Assimetria positiva de 0,9632.
# 
# Apesar da elevada dispersão e da assimetria positiva, o valor máximo observado permaneceu abaixo do limite superior de 8.868,675.
# 
# Esse resultado demonstra que uma distribuição assimétrica pode apresentar elevada variabilidade sem possuir outliers segundo o critério de Tukey.
# 
# Os 11 registros com cobranças acumuladas iguais a zero, anteriormente tratados na camada Silver, foram preservados conforme a regra de negócio aplicada aos clientes com tempo de permanência igual a zero.
# 
# ## 5. Interpretação dos boxplots
# 
# Os boxplots representam a distribuição das variáveis numéricas por meio dos seguintes elementos.
# 
# | Elemento | Interpretação |
# |---|---|
# | Caixa | Intervalo entre o primeiro e o terceiro quartil |
# | Linha interna | Mediana |
# | Losango vermelho | Média aritmética |
# | Bigode inferior | Menor valor observado dentro dos limites |
# | Bigode superior | Maior valor observado dentro dos limites |
# | Pontos externos | Potenciais outliers |
# 
# Os resultados estatísticos indicam que todas as observações estão compreendidas dentro dos limites calculados para suas respectivas variáveis.
# 
# ## 6. Limitações metodológicas
# 
# A ausência de outliers pelo método de Tukey deve ser interpretada considerando o escopo da análise univariada.
# 
# Esse resultado não garante:
# 
# - Normalidade das distribuições.
# - Ausência de inconsistências de negócio.
# - Ausência de anomalias multivariadas.
# - Ausência de observações influentes em modelos estatísticos.
# - Comportamento semelhante entre diferentes segmentos de clientes.
# 
# Os limites inferiores negativos representam resultados matemáticos do método e não estabelecem valores válidos para as regras de negócio.
# 
# As validações de domínio permanecem sob responsabilidade dos controles de qualidade dos dados.
# 
# ## 7. Decisão analítica
# 
# Com base nos resultados obtidos, decidiu-se preservar integralmente os registros analisados.
# 
# | Procedimento | Decisão |
# |---|---|
# | Exclusão de registros | Não aplicada |
# | Winsorização | Não aplicada |
# | Limitação de valores extremos | Não aplicada |
# | Imputação adicional | Não aplicada |
# | Preservação dos registros | 100% |
# | Clientes preservados | 7.043 |
# 
# Nenhuma alteração adicional foi necessária em decorrência desta investigação.
# 
# ## 8. Implicações para a modelagem preditiva
# 
# A preparação dos dados para Machine Learning deverá considerar as características de cada distribuição e os requisitos dos algoritmos selecionados.
# 
# Poderão ser avaliados posteriormente:
# 
# - Padronização das variáveis numéricas.
# - Escalonamento robusto.
# - Transformações logarítmicas.
# - Engenharia de atributos.
# - Investigação de relações não lineares.
# - Identificação de anomalias multivariadas.
# 
# Eventuais transformações deverão ser avaliadas por meio de validação cruzada, com ajuste dos parâmetros de pré-processamento exclusivamente nos dados de treinamento de cada divisão, evitando vazamento de dados.
# 
# ## 9. Conclusão
# 
# A investigação univariada não identificou outliers nas três variáveis numéricas pelo método de Tukey com multiplicador de 1,5.
# 
# Os 7.043 clientes foram preservados para as próximas etapas da análise exploratória.
# 
# ---
# 
# # EN | Outlier Investigation and Interpretation
# 
# ## 1. Objective
# 
# Identify potentially atypical observations in numerical variables, assess the need for additional treatment and document the implications for subsequent analytical and predictive modeling stages.
# 
# The investigation covered 7,043 distinct customers from the `silver.customers` table.
# 
# ## 2. Methodology
# 
# Tukey's method was applied using the interquartile range (IQR) with a multiplier of 1.5.
# 
# | Measure | Definition |
# |---|---|
# | Q1 | First quartile — 25th percentile |
# | Q2 | Median — 50th percentile |
# | Q3 | Third quartile — 75th percentile |
# | IQR | Q3 − Q1 |
# | Lower fence | Q1 − 1.5 × IQR |
# | Upper fence | Q3 + 1.5 × IQR |
# 
# Observations strictly below the lower fence or above the upper fence were classified as potential outliers.
# 
# The method was selected for its resistance to extreme values and because it does not require a normal distribution assumption.
# 
# ## 3. Statistical results
# 
# | Metric | Tenure | Monthly Charges | Total Charges |
# |---|---:|---:|---:|
# | Records | 7,043 | 7,043 | 7,043 |
# | Minimum | 0.00 | 18.25 | 0.00 |
# | First quartile | 9.00 | 35.50 | 398.55 |
# | Median | 29.00 | 70.35 | 1,394.55 |
# | Third quartile | 55.00 | 89.85 | 3,786.60 |
# | Maximum | 72.00 | 118.75 | 8,684.80 |
# | IQR | 46.00 | 54.35 | 3,388.05 |
# | Lower fence | -60.000 | -46.025 | -4,683.525 |
# | Upper fence | 124.000 | 171.375 | 8,868.675 |
# | Lower outliers | 0 | 0 | 0 |
# | Upper outliers | 0 | 0 | 0 |
# | Total outliers | 0 | 0 | 0 |
# | Outlier percentage | 0.00% | 0.00% | 0.00% |
# 
# ## 4. Variable interpretation
# 
# ### 4.1. Customer Tenure
# 
# Customer tenure ranged from 0 to 72 months, with a median of 29 months.
# 
# The middle 50% of observations ranged from 9 to 55 months, corresponding to an interquartile range of 46 months.
# 
# The observed range reflects customers at different stages of their relationship with the company.
# 
# No observation exceeded the statistical fences defined by Tukey's method.
# 
# The diversity in customer tenure warrants further investigation into its association with customer churn.
# 
# ### 4.2. Monthly Charges
# 
# Monthly charges ranged from 18.25 to 118.75, with a median of 70.35.
# 
# The middle 50% of observations ranged from 35.50 to 89.85.
# 
# The difference between the mean of 64.76 and the median of 70.35 is consistent with the previously identified slight negative skewness.
# 
# The observed variability may be further investigated by considering subscribed services, contract types and customer profiles.
# 
# No values were classified as potential outliers under the adopted criterion.
# 
# ### 4.3. Total Charges
# 
# Total charges ranged from 0.00 to 8,684.80, with a median of 1,394.55.
# 
# The middle 50% of observations ranged from 398.55 to 3,786.60.
# 
# The variable presented several relevant statistical characteristics.
# 
# - Mean of 2,279.73.
# - Median of 1,394.55.
# - Standard deviation of 2,266.79.
# - Coefficient of variation of 99.43%.
# - Positive skewness of 0.9632.
# 
# Despite the high dispersion and positive skewness, the maximum observed value remained below the upper fence of 8,868.675.
# 
# This result illustrates that a skewed distribution may exhibit high variability without containing outliers according to Tukey's criterion.
# 
# The 11 records with zero total charges, previously treated in the Silver layer, were preserved according to the business rule applied to customers with zero months of tenure.
# 
# ## 5. Boxplot interpretation
# 
# The boxplots represent numerical distributions through the following elements.
# 
# | Element | Interpretation |
# |---|---|
# | Box | Range between the first and third quartiles |
# | Internal line | Median |
# | Red diamond | Arithmetic mean |
# | Lower whisker | Lowest observed value within the fences |
# | Upper whisker | Highest observed value within the fences |
# | External points | Potential outliers |
# 
# The statistical results indicate that all observations fall within the calculated fences for their respective variables.
# 
# ## 6. Methodological limitations
# 
# The absence of outliers according to Tukey's method should be interpreted within the scope of univariate analysis.
# 
# This result does not guarantee:
# 
# - Normally distributed variables.
# - Absence of business inconsistencies.
# - Absence of multivariate anomalies.
# - Absence of influential observations in statistical models.
# - Similar behavior across customer segments.
# 
# Negative lower fences represent mathematical results and do not define valid business values.
# 
# Domain validation remains the responsibility of data quality controls.
# 
# ## 7. Analytical decision
# 
# Based on the results, all analyzed records were retained.
# 
# | Procedure | Decision |
# |---|---|
# | Record removal | Not applied |
# | Winsorization | Not applied |
# | Extreme value capping | Not applied |
# | Additional imputation | Not applied |
# | Record preservation | 100% |
# | Customers retained | 7,043 |
# 
# No additional changes were required as a result of this investigation.
# 
# ## 8. Implications for predictive modeling
# 
# Data preparation for Machine Learning should consider the characteristics of each distribution and the requirements of the selected algorithms.
# 
# The following approaches may be evaluated in subsequent stages:
# 
# - Numerical standardization.
# - Robust scaling.
# - Logarithmic transformations.
# - Feature engineering.
# - Investigation of nonlinear relationships.
# - Multivariate anomaly detection.
# 
# Potential transformations should be evaluated through cross-validation, fitting preprocessing parameters exclusively on the training data of each split to prevent data leakage.
# 
# ## 9. Conclusion
# 
# The univariate investigation identified no outliers across the three numerical variables using Tukey's method with a multiplier of 1.5.
# 
# All 7,043 customers were retained for subsequent exploratory data analysis.
# 
# ---


# CELL ********************

# ======================================================================
# 14. Análise univariada das variáveis categóricas
# 14. Univariate analysis of categorical variables
# ======================================================================

# ----------------------------------------------------------------------
# 1. Validar os pré-requisitos
# 1. Validate prerequisites
# ----------------------------------------------------------------------

categorical_univariate_completed = False

required_objects = [
    "df_eda",
    "categorical_columns",
    "binary_columns",
    "multiclass_columns",
    "business_key",
    "target_column",
    "expected_rows",
    "project_colors",
    "decimal_places"
]

missing_objects = [
    name for name in required_objects
    if name not in globals()
]

if missing_objects:
    raise RuntimeError(
        f"Objetos ausentes / Missing objects: {missing_objects}"
    )

if not globals().get("outlier_analysis_completed", False):
    raise RuntimeError(
        "Investigação de outliers não concluída / "
        "Outlier investigation not completed"
    )

# ----------------------------------------------------------------------
# 2. Configurar os parâmetros da análise
# 2. Configure analysis parameters
# ----------------------------------------------------------------------

rare_category_threshold = 5.0

expected_binary_variables = 6
expected_multiclass_variables = 10
expected_categorical_variables = 16

expected_cardinality = {
    "gender": 2,
    "senior_citizen": 2,
    "partner": 2,
    "dependents": 2,
    "phone_service": 2,
    "paperless_billing": 2,
    "multiple_lines": 3,
    "internet_service": 3,
    "online_security": 3,
    "online_backup": 3,
    "device_protection": 3,
    "tech_support": 3,
    "streaming_tv": 3,
    "streaming_movies": 3,
    "contract": 3,
    "payment_method": 4
}

# ----------------------------------------------------------------------
# 3. Definir os grupos temáticos
# 3. Define thematic groups
# ----------------------------------------------------------------------

categorical_groups = {

    "demographics": {
        "title_pt": "Perfil demográfico",
        "title_en": "Customer Demographics",
        "columns": [
            "gender",
            "senior_citizen",
            "partner",
            "dependents"
        ]
    },

    "telecommunications": {
        "title_pt": "Telefonia, internet e faturamento",
        "title_en": "Phone, Internet and Billing",
        "columns": [
            "phone_service",
            "multiple_lines",
            "internet_service",
            "paperless_billing"
        ]
    },

    "additional_services": {
        "title_pt": "Serviços adicionais",
        "title_en": "Additional Services",
        "columns": [
            "online_security",
            "online_backup",
            "device_protection",
            "tech_support"
        ]
    },

    "contracts_streaming": {
        "title_pt": "Streaming, contratos e pagamentos",
        "title_en": "Streaming, Contracts and Payments",
        "columns": [
            "streaming_tv",
            "streaming_movies",
            "contract",
            "payment_method"
        ]
    }
}

# ----------------------------------------------------------------------
# 4. Configurar os títulos bilíngues
# 4. Configure bilingual titles
# ----------------------------------------------------------------------

categorical_titles = {

    "gender":
        "Gênero | Gender",

    "senior_citizen":
        "Cliente idoso | Senior Citizen",

    "partner":
        "Parceiro | Partner",

    "dependents":
        "Dependentes | Dependents",

    "phone_service":
        "Serviço telefônico | Phone Service",

    "multiple_lines":
        "Múltiplas linhas | Multiple Lines",

    "internet_service":
        "Internet | Internet Service",

    "paperless_billing":
        "Fatura digital | Paperless Billing",

    "online_security":
        "Segurança online | Online Security",

    "online_backup":
        "Backup online | Online Backup",

    "device_protection":
        "Proteção de dispositivos | Device Protection",

    "tech_support":
        "Suporte técnico | Tech Support",

    "streaming_tv":
        "Streaming de TV | Streaming TV",

    "streaming_movies":
        "Streaming de filmes | Streaming Movies",

    "contract":
        "Tipo de contrato | Contract Type",

    "payment_method":
        "Método de pagamento | Payment Method"
}

# ----------------------------------------------------------------------
# 5. Preparar o DataFrame categórico
# 5. Prepare the categorical DataFrame
# ----------------------------------------------------------------------

categorical_original_snapshot = df_eda.copy(deep=True)

df_categorical = df_eda[
    [business_key] + categorical_columns
].copy(deep=True)

categorical_total_rows = len(df_categorical)

if categorical_total_rows == 0:
    raise ValueError(
        "DataFrame vazio / Empty DataFrame"
    )

grouped_columns = [
    column
    for group in categorical_groups.values()
    for column in group["columns"]
]

if (
    set(grouped_columns) != set(categorical_columns)
    or len(grouped_columns) != len(set(grouped_columns))
):
    raise ValueError(
        "Grupos categóricos inconsistentes / "
        "Inconsistent categorical groups"
    )

# ----------------------------------------------------------------------
# 6. Calcular as frequências e a cardinalidade
# 6. Calculate frequencies and cardinality
# ----------------------------------------------------------------------

categorical_summary_records = []

categorical_frequency_records = []

for column in categorical_columns:

    series = df_categorical[column]

    # Contar valores ausentes
    # Count missing values

    missing_count = int(series.isna().sum())

    # Contar categorias observadas
    # Count observed categories

    cardinality = int(series.nunique(dropna=True))

    # Calcular frequências absolutas
    # Calculate absolute frequencies

    counts = series.value_counts(
        dropna=True
    )

    # Excluir categorias não observadas
    # Exclude unobserved categories

    counts = counts[counts > 0]

    counts = counts.sort_values(
        ascending=False
    )

    if counts.empty:
        raise ValueError(
            f"Sem categorias válidas / "
            f"No valid categories: {column}"
        )

    # Calcular frequências relativas
    # Calculate relative frequencies

    percentages = (
        counts / categorical_total_rows
    ) * 100

    # Identificar categorias predominantes
    # Identify dominant categories

    dominant_count = int(counts.max())

    dominant_categories = [
        str(category)
        for category in counts[
            counts == dominant_count
        ].index
    ]

    dominant_category = " | ".join(
        dominant_categories
    )

    dominant_percentage = (
        dominant_count / categorical_total_rows
    ) * 100

    # Identificar categorias menos frequentes
    # Identify least frequent categories

    minimum_count = int(counts.min())

    least_frequent_categories = [
        str(category)
        for category in counts[
            counts == minimum_count
        ].index
    ]

    least_frequent_category = " | ".join(
        least_frequent_categories
    )

    minimum_percentage = (
        minimum_count / categorical_total_rows
    ) * 100

    # Identificar categorias raras
    # Identify rare categories

    rare_categories_count = int(
        (percentages < rare_category_threshold).sum()
    )

    # Classificar a variável
    # Classify the variable

    variable_type = (
        "Binary"
        if column in binary_columns
        else "Multiclass"
    )

    # Registrar o resumo por variável
    # Store variable-level summary

    categorical_summary_records.append({

        "variable": column,

        "variable_type": variable_type,

        "records": categorical_total_rows,

        "missing_values": missing_count,

        "cardinality": cardinality,

        "expected_cardinality":
            expected_cardinality[column],

        "dominant_category": dominant_category,

        "dominant_count": dominant_count,

        "dominant_pct": dominant_percentage,

        "least_frequent_category":
            least_frequent_category,

        "least_frequent_count": minimum_count,

        "least_frequent_pct": minimum_percentage,

        "rare_categories": rare_categories_count
    })

    # Registrar cada categoria individualmente
    # Store each category individually

    for category, count in counts.items():

        percentage = (
            int(count) / categorical_total_rows
        ) * 100

        categorical_frequency_records.append({

            "variable": column,

            "variable_type": variable_type,

            "category": str(category),

            "customer_count": int(count),

            "percentage": percentage,

            "is_dominant":
                bool(int(count) == dominant_count),

            "is_rare":
                bool(percentage < rare_category_threshold)
        })

# ----------------------------------------------------------------------
# 7. Consolidar os resultados
# 7. Consolidate results
# ----------------------------------------------------------------------

categorical_summary = pd.DataFrame(
    categorical_summary_records
)

categorical_frequencies = pd.DataFrame(
    categorical_frequency_records
)

categorical_frequencies = (
    categorical_frequencies
    .sort_values(
        ["variable", "customer_count", "category"],
        ascending=[True, False, True]
    )
    .reset_index(drop=True)
)

rare_categories_report = (
    categorical_frequencies[
        categorical_frequencies["is_rare"]
    ]
    .copy()
)

# ----------------------------------------------------------------------
# 8. Reconciliar os resultados
# 8. Reconcile results
# ----------------------------------------------------------------------

categorical_reconciliation = (
    categorical_frequencies
    .groupby("variable", as_index=False)
    .agg(
        total_customers=("customer_count", "sum"),
        total_percentage=("percentage", "sum"),
        observed_categories=("category", "nunique")
    )
)

categorical_reconciliation = (
    categorical_reconciliation
    .merge(
        categorical_summary[
            [
                "variable",
                "cardinality",
                "expected_cardinality"
            ]
        ],
        on="variable",
        how="left",
        validate="one_to_one"
    )
)

# ----------------------------------------------------------------------
# 9. Calcular os indicadores consolidados
# 9. Calculate consolidated metrics
# ----------------------------------------------------------------------

total_categorical_variables = len(
    categorical_summary
)

total_binary_variables = int(
    (
        categorical_summary["variable_type"]
        == "Binary"
    ).sum()
)

total_multiclass_variables = int(
    (
        categorical_summary["variable_type"]
        == "Multiclass"
    ).sum()
)

total_observed_categories = len(
    categorical_frequencies
)

total_rare_categories = len(
    rare_categories_report
)

variables_with_rare_categories = int(
    rare_categories_report["variable"].nunique()
)

categorical_missing_values = int(
    categorical_summary["missing_values"].sum()
)

# ----------------------------------------------------------------------
# 10. Validar os resultados estatísticos
# 10. Validate statistical results
# ----------------------------------------------------------------------

categorical_validations = {

    "expected_record_count": (
        categorical_total_rows == expected_rows
    ),

    "unique_customer_ids": (
        df_categorical[business_key].is_unique
        and df_categorical[business_key].notna().all()
    ),

    "expected_categorical_variables": (
        total_categorical_variables
        == expected_categorical_variables
    ),

    "expected_binary_variables": (
        total_binary_variables
        == expected_binary_variables
    ),

    "expected_multiclass_variables": (
        total_multiclass_variables
        == expected_multiclass_variables
    ),

    "target_excluded": (
        target_column not in categorical_columns
    ),

    "business_key_excluded": (
        business_key not in categorical_columns
    ),

    "no_missing_values": (
        categorical_missing_values == 0
    ),

    "valid_cardinality": (
        (
            categorical_summary["cardinality"]
            == categorical_summary["expected_cardinality"]
        ).all()
    ),

    "binary_cardinality": (
        categorical_summary.loc[
            categorical_summary["variable_type"] == "Binary",
            "cardinality"
        ].eq(2).all()
    ),

    "multiclass_cardinality": (
        categorical_summary.loc[
            categorical_summary["variable_type"] == "Multiclass",
            "cardinality"
        ].gt(2).all()
    ),

    "positive_frequencies": (
        categorical_frequencies["customer_count"]
        .gt(0).all()
    ),

    "valid_percentages": (
        categorical_frequencies["percentage"]
        .between(0, 100).all()
    ),

    "frequency_reconciliation": (
        categorical_reconciliation["total_customers"]
        .eq(expected_rows).all()
    ),

    "percentage_reconciliation": (
        np.allclose(
            categorical_reconciliation["total_percentage"],
            100.0,
            atol=1e-8,
            rtol=0
        )
    ),

    "category_reconciliation": (
        (
            categorical_reconciliation["observed_categories"]
            == categorical_reconciliation["cardinality"]
        ).all()
    ),

    "expected_category_count": (
        total_observed_categories
        == sum(expected_cardinality.values())
    ),

    "no_duplicate_category_records": (
        not categorical_frequencies.duplicated(
            subset=["variable", "category"]
        ).any()
    ),

    "all_groups_covered": (
        set(grouped_columns) == set(categorical_columns)
    ),

    "original_dataframe_preserved": (
        df_eda.equals(categorical_original_snapshot)
    )
}

failed_categorical_validations = [
    rule
    for rule, passed in categorical_validations.items()
    if not bool(passed)
]

total_categorical_validations = len(
    categorical_validations
)

passed_categorical_validations = (
    total_categorical_validations
    - len(failed_categorical_validations)
)

if failed_categorical_validations:

    raise ValueError(
        "Falha nas validações / Validation failure: "
        f"{failed_categorical_validations}"
    )

# ----------------------------------------------------------------------
# 11. Exibir o relatório consolidado
# 11. Display consolidated report
# ----------------------------------------------------------------------

print("=" * 70)
print("Análise categórica / Categorical analysis")
print("=" * 70)

print(
    f"Clientes analisados / Analyzed customers: "
    f"{categorical_total_rows}"
)

print(
    f"Variáveis binárias / Binary variables: "
    f"{total_binary_variables}"
)

print(
    f"Variáveis multiclasse / Multiclass variables: "
    f"{total_multiclass_variables}"
)

print(
    f"Variáveis categóricas / Categorical variables: "
    f"{total_categorical_variables}"
)

print(
    f"Categorias observadas / Observed categories: "
    f"{total_observed_categories}"
)

print(
    f"Categorias raras / Rare categories: "
    f"{total_rare_categories}"
)

print(
    f"Variáveis com categorias raras / "
    f"Variables with rare categories: "
    f"{variables_with_rare_categories}"
)

print(
    f"Valores ausentes / Missing values: "
    f"{categorical_missing_values}"
)

print(
    f"Limite de raridade / Rarity threshold: "
    f"{rare_category_threshold:.2f}%"
)

print("-" * 70)

print(
    f"Validações realizadas / Total validations: "
    f"{total_categorical_validations}"
)

print(
    f"Validações aprovadas / Passed validations: "
    f"{passed_categorical_validations}"
)

print(
    f"Validações reprovadas / Failed validations: "
    f"{len(failed_categorical_validations)}"
)

print(
    f"Regras reprovadas / Failed rules: "
    f"{failed_categorical_validations}"
)

print("=" * 70)
print("Validação / Validation: SUCCESS")
print("=" * 70)

# ----------------------------------------------------------------------
# 12. Exibir o resumo das variáveis
# 12. Display variable summary
# ----------------------------------------------------------------------

categorical_summary_report = categorical_summary[
    [
        "variable",
        "variable_type",
        "cardinality",
        "dominant_category",
        "dominant_count",
        "dominant_pct",
        "rare_categories"
    ]
].round(decimal_places)

print("\n01. Resumo das variáveis / Variable summary")

display(categorical_summary_report)

# ----------------------------------------------------------------------
# 13. Exibir as frequências por categoria
# 13. Display category frequencies
# ----------------------------------------------------------------------

categorical_frequency_report = categorical_frequencies[
    [
        "variable",
        "category",
        "customer_count",
        "percentage",
        "is_dominant",
        "is_rare"
    ]
].round(decimal_places)

print("\n02. Frequências por categoria / Category frequencies")

display(categorical_frequency_report)

# ----------------------------------------------------------------------
# 14. Exibir as categorias raras
# 14. Display rare categories
# ----------------------------------------------------------------------

if not rare_categories_report.empty:

    print("\n03. Categorias raras / Rare categories")

    display(
        rare_categories_report.round(decimal_places)
    )

else:

    print(
        "\nNenhuma categoria abaixo do limite de raridade."
    )

    print(
        "No categories below the rarity threshold."
    )

# ----------------------------------------------------------------------
# 15. Configurar as cores das visualizações
# 15. Configure visualization colors
# ----------------------------------------------------------------------

categorical_colors = {

    "dominant": project_colors["primary"],

    "regular": project_colors["secondary"],

    "rare": project_colors["accent"],

    "text": "#203040",

    "neutral": project_colors["neutral"],

    "background": project_colors["background"]
}

# ----------------------------------------------------------------------
# 16. Criar os painéis de visualização
# 16. Create visualization panels
# ----------------------------------------------------------------------

from matplotlib.patches import Patch

categorical_panels_generated = 0

categorical_charts_generated = 0

for group_name, group_config in categorical_groups.items():

    fig, axes = plt.subplots(
        2,
        2,
        figsize=(15, 9)
    )

    fig.patch.set_facecolor(
        categorical_colors["background"]
    )

    fig.subplots_adjust(
        left=0.19,
        right=0.96,
        top=0.84,
        bottom=0.18,
        hspace=0.65,
        wspace=0.85
    )

    fig.suptitle(
        (
            f"{group_config['title_pt']} | "
            f"{group_config['title_en']}"
        ),
        fontsize=17,
        fontweight="bold",
        color=categorical_colors["text"],
        y=0.97
    )

    fig.text(
        0.5,
        0.91,
        (
            f"N = {categorical_total_rows:,} "
            f"clientes | customers"
        ),
        ha="center",
        fontsize=11,
        color=categorical_colors["neutral"]
    )

    for ax, column in zip(
        axes.flatten(),
        group_config["columns"]
    ):

        plot_data = (
            categorical_frequencies[
                categorical_frequencies["variable"]
                == column
            ]
            .sort_values(
                "customer_count",
                ascending=True
            )
            .copy()
        )

        # Traduzir os códigos do indicador de cliente idoso
        # Translate senior citizen indicator codes

        if column == "senior_citizen":

            plot_data["category"] = (
                plot_data["category"]
                .replace({
                    "0": "No",
                    "1": "Yes"
                })
            )

        # Definir as cores conforme a classificação
        # Define colors according to classification

        bar_colors = [

            categorical_colors["rare"]
            if row.is_rare

            else categorical_colors["dominant"]
            if row.is_dominant

            else categorical_colors["regular"]

            for row in plot_data.itertuples()
        ]

        # Construir as barras horizontais
        # Build horizontal bars

        bars = ax.barh(
            plot_data["category"],
            plot_data["percentage"],
            color=bar_colors,
            height=0.58
        )

        # Inserir quantidades e percentuais
        # Add counts and percentages

        for bar, row in zip(
            bars,
            plot_data.itertuples()
        ):

            ax.text(
                bar.get_width() + 1.5,
                bar.get_y() + bar.get_height() / 2,
                (
                    f"{row.customer_count:,} "
                    f"({row.percentage:.2f}%)"
                ),
                va="center",
                ha="left",
                fontsize=9,
                fontweight="bold",
                color=categorical_colors["text"]
            )

        # Configurar os títulos
        # Configure titles

        ax.set_title(
            categorical_titles[column],
            fontsize=11,
            fontweight="bold",
            color=categorical_colors["text"],
            pad=14
        )

        # Configurar os eixos
        # Configure axes

        ax.set_xlim(0, 130)

        ax.set_xticks(
            [0, 25, 50, 75, 100]
        )

        ax.xaxis.set_major_formatter(
            PercentFormatter(xmax=100)
        )

        ax.tick_params(
            axis="x",
            labelsize=9
        )

        ax.tick_params(
            axis="y",
            labelsize=9
        )

        ax.set_ylabel("")

        ax.set_xlabel("")

        ax.grid(
            axis="x",
            linestyle="--",
            linewidth=0.7,
            alpha=0.35
        )

        ax.grid(
            axis="y",
            visible=False
        )

        ax.set_axisbelow(True)

        sns.despine(
            ax=ax,
            top=True,
            right=True,
            left=True
        )

        categorical_charts_generated += 1

    # Configurar a legenda compartilhada
    # Configure shared legend

    legend_elements = [

        Patch(
            facecolor=categorical_colors["dominant"],
            label="Predominante | Dominant"
        ),

        Patch(
            facecolor=categorical_colors["regular"],
            label="Demais categorias | Other categories"
        )
    ]

    if total_rare_categories > 0:

        legend_elements.append(
            Patch(
                facecolor=categorical_colors["rare"],
                label="Rara | Rare"
            )
        )

    fig.legend(
        handles=legend_elements,
        loc="lower center",
        bbox_to_anchor=(0.5, 0.07),
        ncol=len(legend_elements),
        frameon=False,
        fontsize=10,
        columnspacing=2.5
    )

    # Identificar a fonte dos dados
    # Identify the data source

    fig.text(
        0.5,
        0.035,
        (
            "Fonte | Source: IBM Telco Customer Churn "
            "• Microsoft Fabric • silver.customers"
        ),
        ha="center",
        fontsize=9,
        color=categorical_colors["neutral"]
    )

    plt.show()

    plt.close(fig)

    categorical_panels_generated += 1

# ----------------------------------------------------------------------
# 17. Validar a conclusão da análise
# 17. Validate analysis completion
# ----------------------------------------------------------------------

if categorical_charts_generated != total_categorical_variables:

    raise RuntimeError(
        "Quantidade incorreta de gráficos / "
        "Incorrect number of charts"
    )

if categorical_panels_generated != len(categorical_groups):

    raise RuntimeError(
        "Quantidade incorreta de painéis / "
        "Incorrect number of panels"
    )

if not df_eda.equals(categorical_original_snapshot):

    raise RuntimeError(
        "DataFrame original alterado / "
        "Original DataFrame modified"
    )

categorical_univariate_completed = True

print("=" * 70)

print(
    "Análise categórica concluída / "
    "Categorical analysis completed"
)

print("=" * 70)

print(
    f"Variáveis analisadas / Analyzed variables: "
    f"{total_categorical_variables}"
)

print(
    f"Categorias observadas / Observed categories: "
    f"{total_observed_categories}"
)

print(
    f"Painéis gerados / Generated panels: "
    f"{categorical_panels_generated}"
)

print(
    f"Gráficos gerados / Generated charts: "
    f"{categorical_charts_generated}"
)

print(
    f"Validações aprovadas / Passed validations: "
    f"{passed_categorical_validations}"
)

print(
    f"DataFrame preservado / DataFrame preserved: "
    f"{df_eda.equals(categorical_original_snapshot)}"
)

print(
    f"Análise concluída / Analysis completed: "
    f"{categorical_univariate_completed}"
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
# # PT-BR | Interpretação da análise univariada das variáveis categóricas
# 
# ## 1. Objetivo
# 
# Examinar a distribuição das características demográficas, comerciais, contratuais e de utilização dos serviços, identificando padrões de concentração, diversidade de categorias e possíveis hipóteses para investigação do churn.
# 
# A análise contemplou 7.043 clientes distintos provenientes da tabela `silver.customers`.
# 
# ## 2. Metodologia
# 
# A análise univariada das variáveis categóricas considerou as seguintes medidas.
# 
# - Frequência absoluta.
# - Frequência relativa.
# - Cardinalidade.
# - Categoria modal.
# - Percentual de predominância.
# - Identificação de categorias raras.
# - Reconciliação das frequências.
# - Verificação de valores ausentes.
# 
# Foi adotado um limite exploratório de 5% para identificação de categorias raras.
# 
# A variável alvo `churn` e o identificador `customer_id` foram excluídos desta etapa.
# 
# ## 3. Resumo da análise
# 
# | Indicador | Resultado |
# |---|---:|
# | Clientes analisados | 7.043 |
# | Variáveis categóricas | 16 |
# | Variáveis binárias | 6 |
# | Variáveis multiclasse | 10 |
# | Categorias observadas por variável, somadas | 43 |
# | Categorias raras | 0 |
# | Valores ausentes | 0 |
# | Painéis gerados | 4 |
# | Gráficos gerados | 16 |
# | Validações aprovadas | 20 |
# | Validações reprovadas | 0 |
# | DataFrame preservado | Sim |
# 
# ## 4. Distribuição das categorias predominantes
# 
# A tabela apresenta a categoria de maior frequência observada em cada variável.
# 
# | Variável | Cardinalidade | Categoria predominante | Clientes | Percentual |
# |---|---:|---|---:|---:|
# | gender | 2 | Male | 3.555 | 50,4756% |
# | senior_citizen | 2 | 0 | 5.901 | 83,7853% |
# | partner | 2 | No | 3.641 | 51,6967% |
# | dependents | 2 | No | 4.933 | 70,0412% |
# | phone_service | 2 | Yes | 6.361 | 90,3166% |
# | paperless_billing | 2 | Yes | 4.171 | 59,2219% |
# | multiple_lines | 3 | No | 3.390 | 48,1329% |
# | internet_service | 3 | Fiber optic | 3.096 | 43,9585% |
# | online_security | 3 | No | 3.498 | 49,6663% |
# | online_backup | 3 | No | 3.088 | 43,8450% |
# | device_protection | 3 | No | 3.095 | 43,9443% |
# | tech_support | 3 | No | 3.473 | 49,3114% |
# | streaming_tv | 3 | No | 2.810 | 39,8978% |
# | streaming_movies | 3 | No | 2.785 | 39,5428% |
# | contract | 3 | Month-to-month | 3.875 | 55,0192% |
# | payment_method | 4 | Electronic check | 2.365 | 33,5794% |
# 
# ## 5. Interpretação dos resultados
# 
# ### 5.1. Perfil demográfico
# 
# A distribuição de gênero apresentou equilíbrio entre as categorias observadas, com uma participação masculina de 50,48%.
# 
# Os clientes não classificados como idosos representam 83,79% da base, enquanto os clientes classificados como idosos representam aproximadamente 16,21%.
# 
# Em relação à composição familiar, foram observadas as seguintes características.
# 
# - 51,70% dos clientes não possuem parceiro.
# - 70,04% dos clientes não possuem dependentes.
# 
# A distribuição dessas características permite investigar posteriormente possíveis diferenças nas taxas de cancelamento entre os perfis demográficos.
# 
# ### 5.2. Telefonia e internet
# 
# O serviço telefônico apresentou elevada participação na carteira, correspondendo a 90,32% dos clientes.
# 
# Na variável `multiple_lines`, a categoria No apresentou a maior frequência individual, representando 48,13% da base.
# 
# Entre as categorias da variável `internet_service`, a fibra óptica apresentou a maior participação individual, correspondendo a 43,96% dos clientes.
# 
# Esses resultados justificam investigações posteriores sobre a associação entre os serviços contratados, os valores cobrados e o comportamento de cancelamento.
# 
# ### 5.3. Serviços adicionais
# 
# A categoria No apresentou a maior frequência individual nas variáveis relacionadas aos serviços adicionais.
# 
# | Serviço | Clientes na categoria No | Percentual da base |
# |---|---:|---:|
# | Segurança online | 3.498 | 49,67% |
# | Suporte técnico | 3.473 | 49,31% |
# | Proteção de dispositivos | 3.095 | 43,94% |
# | Backup online | 3.088 | 43,84% |
# 
# As categorias No e No internet service possuem significados distintos.
# 
# - No representa clientes com serviço de internet que não contrataram o serviço adicional correspondente.
# - No internet service representa clientes que não possuem serviço de internet.
# 
# Essa distinção deverá ser preservada durante a análise bivariada e avaliada posteriormente na engenharia de atributos.
# 
# Para calcular a taxa de adesão entre clientes elegíveis, será necessário considerar apenas os clientes que possuem serviço de internet.
# 
# A contratação de serviços adicionais poderá ser investigada como uma possível característica associada à retenção.
# 
# ### 5.4. Serviços de streaming
# 
# A categoria No apresentou a maior frequência individual nos dois serviços de streaming.
# 
# | Serviço | Clientes na categoria No | Percentual da base |
# |---|---:|---:|
# | Streaming de televisão | 2.810 | 39,90% |
# | Streaming de filmes | 2.785 | 39,54% |
# 
# As distribuições apresentam percentuais próximos para essa categoria.
# 
# Análises posteriores poderão investigar a contratação conjunta desses serviços e sua associação com cobranças mensais e cancelamento.
# 
# ### 5.5. Modalidade contratual
# 
# Os contratos mensais representam 55,02% da carteira, correspondendo a 3.875 clientes.
# 
# Os contratos anuais e bienais representam conjuntamente os 44,98% restantes.
# 
# A concentração de clientes em contratos mensais constitui uma característica relevante para a investigação do churn.
# 
# A flexibilidade contratual poderá estar associada a diferentes comportamentos de permanência e cancelamento.
# 
# Essa hipótese deverá ser avaliada posteriormente por meio da comparação das taxas de churn entre as modalidades contratuais.
# 
# ### 5.6. Faturamento e métodos de pagamento
# 
# A modalidade de faturamento digital é utilizada por 59,22% dos clientes.
# 
# O cheque eletrônico apresentou a maior frequência individual entre os métodos de pagamento, representando 33,58% da carteira.
# 
# Apesar de ser a modalidade mais frequente, sua participação é inferior a 50%, evidenciando a distribuição dos clientes entre diferentes meios de pagamento.
# 
# As próximas análises deverão investigar possíveis associações entre os métodos de pagamento, o faturamento e o cancelamento.
# 
# ## 6. Cardinalidade e categorias raras
# 
# As 16 variáveis categóricas apresentaram cardinalidade entre duas e quatro categorias.
# 
# | Cardinalidade | Quantidade de variáveis |
# |---|---:|
# | 2 categorias | 6 |
# | 3 categorias | 9 |
# | 4 categorias | 1 |
# 
# Nenhuma categoria apresentou frequência relativa inferior ao limite exploratório de 5%.
# 
# Consequentemente, não foi identificada necessidade de agrupamento de categorias por baixa frequência nesta etapa.
# 
# A baixa cardinalidade observada favorece a aplicação de estratégias de codificação categórica durante a preparação dos dados para Machine Learning.
# 
# ## 7. Hipóteses para investigação
# 
# Com base na distribuição observada, foram estabelecidas as seguintes questões para as próximas etapas.
# 
# 1. Clientes com contratos mensais apresentam maior proporção de churn?
# 2. Existe associação entre o tipo de serviço de internet e o cancelamento?
# 3. Clientes com suporte técnico apresentam maior retenção?
# 4. A contratação de segurança online está associada ao churn?
# 5. Existem diferenças nas taxas de cancelamento entre métodos de pagamento?
# 6. Clientes idosos apresentam comportamento de cancelamento distinto?
# 7. A presença de dependentes está associada à permanência?
# 8. O faturamento digital apresenta associação com o churn?
# 9. A quantidade de serviços contratados está associada à retenção?
# 10. Existem combinações de características associadas a maiores proporções de cancelamento?
# 
# Essas questões representam hipóteses exploratórias que deverão ser avaliadas nas análises bivariadas e multivariadas.
# 
# ## 8. Implicações para a modelagem preditiva
# 
# A preparação das variáveis categóricas deverá considerar as seguintes estratégias.
# 
# - Codificação binária de variáveis com duas categorias.
# - One-Hot Encoding para variáveis nominais multiclasse.
# - Avaliação do significado das categorias relacionadas à ausência de serviços.
# - Investigação de redundância entre variáveis.
# - Avaliação da associação com a variável alvo.
# - Criação de atributos derivados dos serviços contratados.
# - Tratamento de categorias desconhecidas em dados futuros.
# - Avaliação de possíveis diferenças de desempenho entre grupos demográficos.
# 
# Os procedimentos de codificação deverão ser ajustados exclusivamente nos dados de treinamento dentro do processo de validação, evitando vazamento de dados.
# 
# ## 9. Limitações da análise
# 
# A análise univariada descreve a distribuição individual das características dos clientes.
# 
# Os resultados obtidos nesta etapa não permitem concluir quais variáveis apresentam maior associação com o churn ou quais possuem maior capacidade preditiva.
# 
# A predominância de uma categoria também não implica maior probabilidade de cancelamento.
# 
# Essas relações serão investigadas nas próximas etapas.
# 
# ## 10. Conclusão
# 
# A análise univariada das variáveis categóricas foi concluída com sucesso.
# 
# Foram identificadas 43 combinações de variável e categoria distribuídas entre 16 variáveis explicativas, sem valores ausentes ou categorias abaixo do limite de raridade adotado.
# 
# Todos os 7.043 registros foram preservados.
# 
# Os resultados estabelecem uma base para a investigação das relações entre características dos clientes e o comportamento de cancelamento.
# 
# ---
# 
# # EN | Interpretation of Univariate Categorical Analysis
# 
# ## 1. Objective
# 
# Examine the distribution of customer demographic, commercial, contractual and service subscription characteristics, identifying concentration patterns, category diversity and potential hypotheses for churn investigation.
# 
# The analysis covered 7,043 distinct customers from the `silver.customers` table.
# 
# ## 2. Methodology
# 
# The univariate categorical analysis considered the following measures.
# 
# - Absolute frequency.
# - Relative frequency.
# - Cardinality.
# - Modal category.
# - Dominant category percentage.
# - Rare category identification.
# - Frequency reconciliation.
# - Missing value verification.
# 
# An exploratory threshold of 5% was adopted to identify rare categories.
# 
# The target variable `churn` and the identifier `customer_id` were excluded from this stage.
# 
# ## 3. Analysis summary
# 
# | Metric | Result |
# |---|---:|
# | Customers analyzed | 7,043 |
# | Categorical variables | 16 |
# | Binary variables | 6 |
# | Multiclass variables | 10 |
# | Observed variable-category combinations | 43 |
# | Rare categories | 0 |
# | Missing values | 0 |
# | Generated panels | 4 |
# | Generated charts | 16 |
# | Passed validations | 20 |
# | Failed validations | 0 |
# | DataFrame preserved | Yes |
# 
# ## 4. Distribution of dominant categories
# 
# The following table presents the most frequent category observed for each variable.
# 
# | Variable | Cardinality | Dominant category | Customers | Percentage |
# |---|---:|---|---:|---:|
# | gender | 2 | Male | 3,555 | 50.4756% |
# | senior_citizen | 2 | 0 | 5,901 | 83.7853% |
# | partner | 2 | No | 3,641 | 51.6967% |
# | dependents | 2 | No | 4,933 | 70.0412% |
# | phone_service | 2 | Yes | 6,361 | 90.3166% |
# | paperless_billing | 2 | Yes | 4,171 | 59.2219% |
# | multiple_lines | 3 | No | 3,390 | 48.1329% |
# | internet_service | 3 | Fiber optic | 3,096 | 43.9585% |
# | online_security | 3 | No | 3,498 | 49.6663% |
# | online_backup | 3 | No | 3,088 | 43.8450% |
# | device_protection | 3 | No | 3,095 | 43.9443% |
# | tech_support | 3 | No | 3,473 | 49.3114% |
# | streaming_tv | 3 | No | 2,810 | 39.8978% |
# | streaming_movies | 3 | No | 2,785 | 39.5428% |
# | contract | 3 | Month-to-month | 3,875 | 55.0192% |
# | payment_method | 4 | Electronic check | 2,365 | 33.5794% |
# 
# ## 5. Interpretation of results
# 
# ### 5.1. Customer demographics
# 
# Gender distribution was relatively balanced, with male customers accounting for 50.48% of the dataset.
# 
# Customers not classified as senior citizens accounted for 83.79%, while senior citizens represented approximately 16.21%.
# 
# The following characteristics were observed regarding household composition.
# 
# - 51.70% of customers did not have a partner.
# - 70.04% of customers did not have dependents.
# 
# These distributions support further investigation into potential differences in churn rates across demographic profiles.
# 
# ### 5.2. Phone and internet services
# 
# Phone service showed high adoption, accounting for 90.32% of customers.
# 
# For the `multiple_lines` variable, No was the most frequent individual category, representing 48.13% of the dataset.
# 
# Fiber optic was the most frequent category of `internet_service`, accounting for 43.96% of customers.
# 
# These findings support further investigation into the relationships between subscribed services, customer charges and churn behavior.
# 
# ### 5.3. Additional services
# 
# No was the most frequent individual category across additional service variables.
# 
# | Service | Customers in the No category | Dataset percentage |
# |---|---:|---:|
# | Online security | 3,498 | 49.67% |
# | Technical support | 3,473 | 49.31% |
# | Device protection | 3,095 | 43.94% |
# | Online backup | 3,088 | 43.84% |
# 
# The categories No and No internet service have distinct meanings.
# 
# - No represents customers with internet service who did not subscribe to the corresponding additional service.
# - No internet service represents customers without internet service.
# 
# This distinction should be preserved during bivariate analysis and evaluated during feature engineering.
# 
# Calculating adoption rates among eligible customers requires considering only customers with internet service.
# 
# Additional service subscriptions may be investigated as potential characteristics associated with customer retention.
# 
# ### 5.4. Streaming services
# 
# No was the most frequent individual category for both streaming services.
# 
# | Service | Customers in the No category | Dataset percentage |
# |---|---:|---:|
# | Streaming TV | 2,810 | 39.90% |
# | Streaming movies | 2,785 | 39.54% |
# 
# The two services showed similar percentages for this category.
# 
# Further analyses may investigate joint subscriptions and their association with monthly charges and churn.
# 
# ### 5.5. Contract type
# 
# Month-to-month contracts accounted for 55.02% of the customer base, corresponding to 3,875 customers.
# 
# One-year and two-year contracts jointly accounted for the remaining 44.98%.
# 
# The concentration of customers in month-to-month contracts represents a relevant characteristic for churn investigation.
# 
# Contractual flexibility may be associated with different customer tenure and cancellation patterns.
# 
# This hypothesis should be evaluated by comparing churn rates across contract types.
# 
# ### 5.6. Billing and payment methods
# 
# Paperless billing was used by 59.22% of customers.
# 
# Electronic check was the most frequent individual payment method, accounting for 33.58% of the customer base.
# 
# Although it was the most frequent payment method, its share was below 50%, reflecting the distribution of customers across multiple payment options.
# 
# Subsequent analyses should investigate potential associations between payment methods, billing preferences and churn.
# 
# ## 6. Cardinality and rare categories
# 
# The 16 categorical variables presented cardinality ranging from two to four categories.
# 
# | Cardinality | Number of variables |
# |---|---:|
# | 2 categories | 6 |
# | 3 categories | 9 |
# | 4 categories | 1 |
# 
# No category presented a relative frequency below the exploratory threshold of 5%.
# 
# Consequently, no category grouping based on low frequency was required at this stage.
# 
# The observed low cardinality facilitates the application of categorical encoding strategies during Machine Learning preparation.
# 
# ## 7. Hypotheses for further investigation
# 
# Based on the observed distributions, the following questions were established for subsequent analytical stages.
# 
# 1. Do customers with month-to-month contracts exhibit higher churn rates?
# 2. Is internet service type associated with customer churn?
# 3. Do customers with technical support exhibit higher retention?
# 4. Is online security adoption associated with churn?
# 5. Do churn rates differ across payment methods?
# 6. Do senior citizens exhibit different churn patterns?
# 7. Is having dependents associated with customer tenure?
# 8. Is paperless billing associated with churn?
# 9. Is the number of subscribed services associated with retention?
# 10. Are specific combinations of customer characteristics associated with higher churn rates?
# 
# These questions represent exploratory hypotheses to be assessed through bivariate and multivariate analyses.
# 
# ## 8. Implications for predictive modeling
# 
# Categorical variable preparation should consider the following strategies.
# 
# - Binary encoding for variables with two categories.
# - One-Hot Encoding for multiclass nominal variables.
# - Evaluation of categories representing service availability.
# - Investigation of redundancy among variables.
# - Assessment of associations with the target variable.
# - Feature engineering based on subscribed services.
# - Handling of previously unseen categories in future data.
# - Assessment of potential performance differences across demographic groups.
# 
# Encoding procedures should be fitted exclusively on training data within the validation process to prevent data leakage.
# 
# ## 9. Analytical limitations
# 
# Univariate analysis describes the individual distribution of customer characteristics.
# 
# The results obtained at this stage do not establish which variables have stronger associations with churn or greater predictive ability.
# 
# Category predominance does not imply a higher probability of cancellation.
# 
# These relationships will be investigated in subsequent stages.
# 
# ## 10. Conclusion
# 
# The univariate categorical analysis was successfully completed.
# 
# A total of 43 variable-category combinations were identified across 16 explanatory variables, with no missing values or categories below the adopted rarity threshold.
# 
# All 7,043 records were retained.
# 
# The results establish a foundation for investigating relationships between customer characteristics and churn behavior.
# 
# ---


# CELL ********************

# ======================================================================
# 16. Análise bivariada das variáveis numéricas por churn
# 16. Bivariate analysis of numerical variables by churn
# ======================================================================

# ----------------------------------------------------------------------
# 1. Validar os pré-requisitos
# 1. Validate prerequisites
# ----------------------------------------------------------------------

numerical_bivariate_completed = False

required_objects = [
    "df_eda",
    "numerical_columns",
    "business_key",
    "target_column",
    "expected_rows",
    "project_colors",
    "churn_palette",
    "decimal_places"
]

missing_objects = [
    name for name in required_objects
    if name not in globals()
]

if missing_objects:
    raise RuntimeError(
        f"Objetos ausentes / Missing objects: {missing_objects}"
    )

if not globals().get("categorical_univariate_completed", False):
    raise RuntimeError(
        "Análise categórica não concluída / "
        "Categorical analysis not completed"
    )

# ----------------------------------------------------------------------
# 2. Configurar os parâmetros
# 2. Configure parameters
# ----------------------------------------------------------------------

from matplotlib.patches import Patch
from matplotlib.lines import Line2D
from matplotlib.ticker import PercentFormatter

bivariate_classes = ["No", "Yes"]

bivariate_expected_counts = {
    "No": 5174,
    "Yes": 1869
}

bivariate_expected_variables = [
    "tenure",
    "monthly_charges",
    "total_charges"
]

bivariate_labels = {
    "No": "Sem cancelamento | Non-churned",
    "Yes": "Com cancelamento | Churned"
}

bivariate_plot_config = {

    "tenure": {
        "title_pt": "Tempo de permanência por churn",
        "title_en": "Customer Tenure by Churn",
        "xlabel": "Permanência em meses | Tenure in months",
        "bins": np.arange(-0.5, 73.5, 1)
    },

    "monthly_charges": {
        "title_pt": "Cobranças mensais por churn",
        "title_en": "Monthly Charges by Churn",
        "xlabel": "Cobrança mensal | Monthly charges",
        "bins": 30
    },

    "total_charges": {
        "title_pt": "Cobranças acumuladas por churn",
        "title_en": "Total Charges by Churn",
        "xlabel": "Cobrança acumulada | Total charges",
        "bins": 30
    }
}

# ----------------------------------------------------------------------
# 3. Preparar o DataFrame
# 3. Prepare the DataFrame
# ----------------------------------------------------------------------

bivariate_original_snapshot = df_eda.copy(deep=True)

bivariate_required_columns = (
    [business_key, target_column]
    + bivariate_expected_variables
)

bivariate_missing_columns = [
    column
    for column in bivariate_required_columns
    if column not in df_eda.columns
]

if bivariate_missing_columns:
    raise ValueError(
        f"Colunas ausentes / Missing columns: "
        f"{bivariate_missing_columns}"
    )

df_numerical_bivariate = df_eda[
    bivariate_required_columns
].copy(deep=True)

if set(numerical_columns) != set(
    bivariate_expected_variables
):
    raise ValueError(
        "Variáveis numéricas inesperadas / "
        "Unexpected numerical variables"
    )

if df_numerical_bivariate.isna().any().any():
    raise ValueError(
        "Valores ausentes encontrados / Missing values found"
    )

if not np.isfinite(
    df_numerical_bivariate[
        bivariate_expected_variables
    ].to_numpy(dtype=float)
).all():
    raise ValueError(
        "Valores não finitos / Non-finite values"
    )

# ----------------------------------------------------------------------
# 4. Verificar a distribuição dos grupos
# 4. Check group distribution
# ----------------------------------------------------------------------

bivariate_group_counts = (
    df_numerical_bivariate
    .groupby(
        target_column,
        observed=True
    )
    .size()
    .to_dict()
)

if bivariate_group_counts != bivariate_expected_counts:
    raise ValueError(
        "Distribuição de churn divergente / "
        f"Unexpected churn distribution: "
        f"{bivariate_group_counts}"
    )

# ----------------------------------------------------------------------
# 5. Calcular as estatísticas por grupo
# 5. Calculate group-level statistics
# ----------------------------------------------------------------------

bivariate_statistics_records = []

for column in bivariate_expected_variables:

    for churn_class in bivariate_classes:

        group_series = df_numerical_bivariate.loc[
            df_numerical_bivariate[target_column]
            == churn_class,
            column
        ]

        group_count = int(group_series.count())

        group_mean = float(group_series.mean())

        group_median = float(group_series.median())

        group_std = float(group_series.std(ddof=1))

        group_min = float(group_series.min())

        group_max = float(group_series.max())

        group_q1 = float(group_series.quantile(0.25))

        group_q3 = float(group_series.quantile(0.75))

        group_iqr = group_q3 - group_q1

        group_range = group_max - group_min

        group_cv = (
            group_std / group_mean * 100
            if group_mean != 0
            else np.nan
        )

        group_skewness = float(group_series.skew())

        bivariate_statistics_records.append({

            "variable": column,

            "churn": churn_class,

            "customer_count": group_count,

            "mean": group_mean,

            "median": group_median,

            "std": group_std,

            "min": group_min,

            "q1": group_q1,

            "q3": group_q3,

            "max": group_max,

            "iqr": group_iqr,

            "range": group_range,

            "cv_pct": group_cv,

            "skewness": group_skewness
        })

bivariate_numerical_statistics = pd.DataFrame(
    bivariate_statistics_records
)

# ----------------------------------------------------------------------
# 6. Calcular diferenças entre os grupos
# 6. Calculate differences between groups
# ----------------------------------------------------------------------

bivariate_comparison_records = []

for column in bivariate_expected_variables:

    variable_statistics = (
        bivariate_numerical_statistics[
            bivariate_numerical_statistics["variable"]
            == column
        ]
        .set_index("churn")
    )

    # Grupo de referência
    # Reference group

    mean_no = float(
        variable_statistics.loc["No", "mean"]
    )

    median_no = float(
        variable_statistics.loc["No", "median"]
    )

    std_no = float(
        variable_statistics.loc["No", "std"]
    )

    # Grupo com cancelamento
    # Churned group

    mean_yes = float(
        variable_statistics.loc["Yes", "mean"]
    )

    median_yes = float(
        variable_statistics.loc["Yes", "median"]
    )

    std_yes = float(
        variable_statistics.loc["Yes", "std"]
    )

    # Diferenças absolutas entre médias
    # Absolute differences between means

    mean_difference = mean_yes - mean_no

    # Diferenças percentuais entre médias
    # Percentage differences between means

    mean_difference_pct = (
        mean_difference / mean_no * 100
        if mean_no != 0
        else np.nan
    )

    # Diferenças absolutas entre medianas
    # Absolute differences between medians

    median_difference = median_yes - median_no

    # Diferenças percentuais entre medianas
    # Percentage differences between medians

    median_difference_pct = (
        median_difference / median_no * 100
        if median_no != 0
        else np.nan
    )

    # Diferenças entre desvios padrão
    # Differences between standard deviations

    std_difference = std_yes - std_no

    # Identificar a direção das diferenças
    # Identify the direction of differences

    if np.isclose(
        mean_difference,
        0,
        atol=1e-10,
        rtol=0
    ):

        mean_direction = "Equal"

    elif mean_difference > 0:

        mean_direction = "Higher in churned"

    else:

        mean_direction = "Lower in churned"

    if np.isclose(
        median_difference,
        0,
        atol=1e-10,
        rtol=0
    ):

        median_direction = "Equal"

    elif median_difference > 0:

        median_direction = "Higher in churned"

    else:

        median_direction = "Lower in churned"

    bivariate_comparison_records.append({

        "variable": column,

        "mean_no": mean_no,

        "mean_yes": mean_yes,

        "mean_difference": mean_difference,

        "mean_difference_pct": mean_difference_pct,

        "median_no": median_no,

        "median_yes": median_yes,

        "median_difference": median_difference,

        "median_difference_pct": median_difference_pct,

        "std_no": std_no,

        "std_yes": std_yes,

        "std_difference": std_difference,

        "mean_direction": mean_direction,

        "median_direction": median_direction
    })

bivariate_numerical_comparison = pd.DataFrame(
    bivariate_comparison_records
)

# ----------------------------------------------------------------------
# 7. Reconciliar as médias ponderadas
# 7. Reconcile weighted means
# ----------------------------------------------------------------------

bivariate_reconciliation_records = []

for column in bivariate_expected_variables:

    variable_statistics = (
        bivariate_numerical_statistics[
            bivariate_numerical_statistics["variable"]
            == column
        ]
    )

    weighted_mean = np.average(
        variable_statistics["mean"],
        weights=variable_statistics["customer_count"]
    )

    original_mean = float(
        df_numerical_bivariate[column].mean()
    )

    reconciled_count = int(
        variable_statistics["customer_count"].sum()
    )

    bivariate_reconciliation_records.append({

        "variable": column,

        "original_mean": original_mean,

        "weighted_mean": float(weighted_mean),

        "difference": float(
            weighted_mean - original_mean
        ),

        "reconciled_count": reconciled_count,

        "mean_matches": bool(
            np.isclose(
                weighted_mean,
                original_mean,
                atol=1e-8,
                rtol=0
            )
        )
    })

bivariate_numerical_reconciliation = pd.DataFrame(
    bivariate_reconciliation_records
)

# ----------------------------------------------------------------------
# 8. Validar os resultados
# 8. Validate results
# ----------------------------------------------------------------------

bivariate_validations = {

    "expected_row_count": (
        len(df_numerical_bivariate) == expected_rows
    ),

    "unique_customer_ids": (
        df_numerical_bivariate[business_key].is_unique
    ),

    "no_missing_values": (
        not df_numerical_bivariate.isna().any().any()
    ),

    "expected_numerical_variables": (
        len(bivariate_expected_variables) == 3
    ),

    "valid_target_classes": (
        set(
            df_numerical_bivariate[target_column]
            .unique()
        ) == set(bivariate_classes)
    ),

    "expected_non_churned_count": (
        bivariate_group_counts["No"] == 5174
    ),

    "expected_churned_count": (
        bivariate_group_counts["Yes"] == 1869
    ),

    "expected_statistics_rows": (
        len(bivariate_numerical_statistics) == 6
    ),

    "expected_comparison_rows": (
        len(bivariate_numerical_comparison) == 3
    ),

    "no_duplicate_group_statistics": (
        not bivariate_numerical_statistics.duplicated(
            subset=["variable", "churn"]
        ).any()
    ),

    "valid_quartile_order": (
        (
            bivariate_numerical_statistics["min"]
            <= bivariate_numerical_statistics["q1"]
        )
        &
        (
            bivariate_numerical_statistics["q1"]
            <= bivariate_numerical_statistics["median"]
        )
        &
        (
            bivariate_numerical_statistics["median"]
            <= bivariate_numerical_statistics["q3"]
        )
        &
        (
            bivariate_numerical_statistics["q3"]
            <= bivariate_numerical_statistics["max"]
        )
    ).all(),

    "non_negative_std": (
        bivariate_numerical_statistics["std"]
        .ge(0).all()
    ),

    "non_negative_iqr": (
        bivariate_numerical_statistics["iqr"]
        .ge(0).all()
    ),

    "valid_group_means": (
        (
            bivariate_numerical_statistics["mean"]
            >= bivariate_numerical_statistics["min"]
        )
        &
        (
            bivariate_numerical_statistics["mean"]
            <= bivariate_numerical_statistics["max"]
        )
    ).all(),

    "customer_count_reconciliation": (
        bivariate_numerical_reconciliation[
            "reconciled_count"
        ].eq(expected_rows).all()
    ),

    "weighted_mean_reconciliation": (
        bivariate_numerical_reconciliation[
            "mean_matches"
        ].all()
    ),

    "mean_difference_consistency": (
        np.allclose(
            bivariate_numerical_comparison[
                "mean_difference"
            ],
            bivariate_numerical_comparison["mean_yes"]
            - bivariate_numerical_comparison["mean_no"]
        )
    ),

    "median_difference_consistency": (
        np.allclose(
            bivariate_numerical_comparison[
                "median_difference"
            ],
            bivariate_numerical_comparison["median_yes"]
            - bivariate_numerical_comparison["median_no"]
        )
    ),

    "finite_statistics": (
        np.isfinite(
            bivariate_numerical_statistics
            .select_dtypes(include="number")
            .to_numpy()
        ).all()
    ),

    "original_dataframe_preserved": (
        df_eda.equals(bivariate_original_snapshot)
    )
}

failed_bivariate_validations = [
    rule
    for rule, passed in bivariate_validations.items()
    if not bool(passed)
]

total_bivariate_validations = len(
    bivariate_validations
)

passed_bivariate_validations = (
    total_bivariate_validations
    - len(failed_bivariate_validations)
)

if failed_bivariate_validations:

    raise ValueError(
        "Falha nas validações / Validation failure: "
        f"{failed_bivariate_validations}"
    )

# ----------------------------------------------------------------------
# 9. Exibir as tabelas analíticas
# 9. Display analytical tables
# ----------------------------------------------------------------------

print("=" * 70)
print("Análise bivariada numérica / Numerical bivariate analysis")
print("=" * 70)

print("\n01. Estatísticas por grupo / Group statistics")

bivariate_group_report = (
    bivariate_numerical_statistics[
        [
            "variable",
            "churn",
            "customer_count",
            "mean",
            "median",
            "std",
            "q1",
            "q3",
            "iqr"
        ]
    ]
    .round(decimal_places)
)

display(bivariate_group_report)

print("\n02. Comparação das médias / Mean comparison")

bivariate_mean_report = (
    bivariate_numerical_comparison[
        [
            "variable",
            "mean_no",
            "mean_yes",
            "mean_difference",
            "mean_difference_pct",
            "mean_direction"
        ]
    ]
    .round(decimal_places)
)

display(bivariate_mean_report)

print("\n03. Comparação das medianas / Median comparison")

bivariate_median_report = (
    bivariate_numerical_comparison[
        [
            "variable",
            "median_no",
            "median_yes",
            "median_difference",
            "median_difference_pct",
            "median_direction"
        ]
    ]
    .round(decimal_places)
)

display(bivariate_median_report)

print("\n04. Reconciliação estatística / Statistical reconciliation")

display(
    bivariate_numerical_reconciliation.round(
        decimal_places
    )
)

# ----------------------------------------------------------------------
# 10. Construir os painéis gráficos
# 10. Build visualization panels
# ----------------------------------------------------------------------

bivariate_panels_generated = 0
bivariate_charts_generated = 0

for column in bivariate_expected_variables:

    config = bivariate_plot_config[column]

    fig, axes = plt.subplots(
        1,
        2,
        figsize=(15, 6.5)
    )

    fig.patch.set_facecolor(
        project_colors["background"]
    )

    fig.subplots_adjust(
        left=0.08,
        right=0.97,
        top=0.76,
        bottom=0.26,
        wspace=0.35
    )

    fig.suptitle(
        (
            f"{config['title_pt']} | "
            f"{config['title_en']}"
        ),
        fontsize=16,
        fontweight="bold",
        color="#203040",
        y=0.96
    )

    fig.text(
        0.5,
        0.87,
        (
            f"N = {len(df_numerical_bivariate):,}"
            f"     |     No = "
            f"{bivariate_group_counts['No']:,}"
            f"     |     Yes = "
            f"{bivariate_group_counts['Yes']:,}"
        ),
        ha="center",
        fontsize=11,
        color=project_colors["neutral"]
    )

    # ------------------------------------------------------------------
    # 10.1. Boxplot comparativo
    # 10.1. Comparative boxplot
    # ------------------------------------------------------------------

    ax_box = axes[0]

    sns.boxplot(
        data=df_numerical_bivariate,
        x=target_column,
        y=column,
        hue=target_column,
        order=bivariate_classes,
        hue_order=bivariate_classes,
        palette=churn_palette,
        dodge=False,
        legend=False,
        width=0.52,
        saturation=0.85,
        linewidth=1.4,
        showmeans=True,
        whis=1.5,

        meanprops={
            "marker": "D",
            "markerfacecolor": "white",
            "markeredgecolor": "#203040",
            "markersize": 7
        },

        medianprops={
            "color": "#202020",
            "linewidth": 2.2
        },

        flierprops={
            "marker": "o",
            "markersize": 3,
            "alpha": 0.45
        },

        ax=ax_box
    )

    ax_box.set_title(
        "Distribuição por grupo | Group Distribution",
        fontsize=11,
        fontweight="bold",
        pad=15
    )

    ax_box.set_xlabel("")

    ax_box.set_ylabel(
        config["xlabel"],
        fontsize=10
    )

    ax_box.set_xticks(
        [0, 1],
        labels=[
            "Sem cancelamento\nNon-churned",
            "Com cancelamento\nChurned"
        ]
    )

    ax_box.tick_params(
        axis="both",
        labelsize=9
    )

    ax_box.grid(
        axis="y",
        linestyle="--",
        alpha=0.35
    )

    ax_box.grid(
        axis="x",
        visible=False
    )

    ax_box.set_axisbelow(True)

    sns.despine(ax=ax_box)

    bivariate_charts_generated += 1

    # ------------------------------------------------------------------
    # 10.2. Histograma proporcional
    # 10.2. Proportional histogram
    # ------------------------------------------------------------------

    ax_hist = axes[1]

    sns.histplot(
        data=df_numerical_bivariate,
        x=column,
        hue=target_column,
        hue_order=bivariate_classes,
        palette=churn_palette,
        bins=config["bins"],
        stat="percent",
        common_norm=False,
        common_bins=True,
        element="step",
        multiple="layer",
        fill=True,
        alpha=0.30,
        linewidth=1.5,
        legend=False,
        ax=ax_hist
    )

    ax_hist.set_title(
        "Frequência relativa | Relative Frequency",
        fontsize=11,
        fontweight="bold",
        pad=15
    )

    ax_hist.set_xlabel(
        config["xlabel"],
        fontsize=10,
        labelpad=10
    )

    ax_hist.set_ylabel(
        "Percentual do grupo | Group percentage",
        fontsize=10
    )

    ax_hist.yaxis.set_major_formatter(
        PercentFormatter(
            xmax=100,
            decimals=1
        )
    )

    ax_hist.tick_params(
        axis="both",
        labelsize=9
    )

    ax_hist.grid(
        axis="y",
        linestyle="--",
        alpha=0.35
    )

    ax_hist.grid(
        axis="x",
        visible=False
    )

    ax_hist.set_axisbelow(True)

    sns.despine(ax=ax_hist)

    bivariate_charts_generated += 1

    # ------------------------------------------------------------------
    # 10.3. Legenda compartilhada
    # 10.3. Shared legend
    # ------------------------------------------------------------------

    legend_elements = [

        Patch(
            facecolor=churn_palette["No"],
            label=bivariate_labels["No"]
        ),

        Patch(
            facecolor=churn_palette["Yes"],
            label=bivariate_labels["Yes"]
        ),

        Line2D(
            [0],
            [0],
            marker="D",
            linestyle="None",
            markerfacecolor="white",
            markeredgecolor="#203040",
            markersize=7,
            label="Média | Mean"
        ),

        Line2D(
            [0],
            [0],
            color="#202020",
            linewidth=2.2,
            label="Mediana | Median"
        )
    ]

    fig.legend(
        handles=legend_elements,
        loc="lower center",
        bbox_to_anchor=(0.5, 0.085),
        ncol=4,
        frameon=False,
        fontsize=9,
        columnspacing=2.0
    )

    # ------------------------------------------------------------------
    # 10.4. Identificar a fonte
    # 10.4. Identify the data source
    # ------------------------------------------------------------------

    fig.text(
        0.5,
        0.035,
        (
            "Fonte | Source: IBM Telco Customer Churn "
            "• Microsoft Fabric • silver.customers"
        ),
        ha="center",
        fontsize=9,
        color=project_colors["neutral"]
    )

    plt.show()

    plt.close(fig)

    bivariate_panels_generated += 1

# ----------------------------------------------------------------------
# 11. Validar a geração dos gráficos
# 11. Validate chart generation
# ----------------------------------------------------------------------

if bivariate_panels_generated != 3:
    raise RuntimeError(
        "Quantidade incorreta de painéis / "
        "Incorrect number of panels"
    )

if bivariate_charts_generated != 6:
    raise RuntimeError(
        "Quantidade incorreta de gráficos / "
        "Incorrect number of charts"
    )

if not df_eda.equals(bivariate_original_snapshot):
    raise RuntimeError(
        "DataFrame original alterado / "
        "Original DataFrame modified"
    )

numerical_bivariate_completed = True

# ----------------------------------------------------------------------
# 12. Apresentar o resumo final
# 12. Display final summary
# ----------------------------------------------------------------------

print("=" * 70)

print(
    "Análise bivariada numérica / "
    "Numerical bivariate analysis"
)

print("=" * 70)

print(
    f"Clientes analisados / Analyzed customers: "
    f"{len(df_numerical_bivariate)}"
)

print(
    f"Sem cancelamento / Non-churned: "
    f"{bivariate_group_counts['No']}"
)

print(
    f"Com cancelamento / Churned: "
    f"{bivariate_group_counts['Yes']}"
)

print(
    f"Variáveis analisadas / Analyzed variables: "
    f"{len(bivariate_expected_variables)}"
)

for _, row in bivariate_numerical_comparison.iterrows():

    print("-" * 70)

    print(
        f"Variável / Variable: {row['variable']}"
    )

    print(
        f"  Média No / Mean No: "
        f"{row['mean_no']:.4f}"
    )

    print(
        f"  Média Yes / Mean Yes: "
        f"{row['mean_yes']:.4f}"
    )

    print(
        f"  Diferença média / Mean difference: "
        f"{row['mean_difference']:.4f}"
    )

    print(
        f"  Diferença percentual / Percentage difference: "
        f"{row['mean_difference_pct']:.4f}%"
    )

    print(
        f"  Mediana No / Median No: "
        f"{row['median_no']:.4f}"
    )

    print(
        f"  Mediana Yes / Median Yes: "
        f"{row['median_yes']:.4f}"
    )

    print(
        f"  Diferença mediana / Median difference: "
        f"{row['median_difference']:.4f}"
    )

    print(
        f"  Diferença percentual mediana / "
        f"Median percentage difference: "
        f"{row['median_difference_pct']:.4f}%"
    )

print("-" * 70)

print(
    f"Painéis gerados / Generated panels: "
    f"{bivariate_panels_generated}"
)

print(
    f"Gráficos gerados / Generated charts: "
    f"{bivariate_charts_generated}"
)

print(
    f"Validações realizadas / Total validations: "
    f"{total_bivariate_validations}"
)

print(
    f"Validações aprovadas / Passed validations: "
    f"{passed_bivariate_validations}"
)

print(
    f"Validações reprovadas / Failed validations: "
    f"{len(failed_bivariate_validations)}"
)

print(
    f"Regras reprovadas / Failed rules: "
    f"{failed_bivariate_validations}"
)

print(
    f"DataFrame preservado / DataFrame preserved: "
    f"{df_eda.equals(bivariate_original_snapshot)}"
)

print(
    f"Análise concluída / Analysis completed: "
    f"{numerical_bivariate_completed}"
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
# # PT-BR | Interpretação da análise bivariada das variáveis numéricas
# 
# ## 1. Objetivo
# 
# Investigar as diferenças nas distribuições das variáveis numéricas entre clientes com e sem cancelamento, identificando associações exploratórias que possam contribuir para a compreensão do churn e para o desenvolvimento de estratégias de retenção.
# 
# Foram analisadas as seguintes variáveis.
# 
# - `tenure`
# - `monthly_charges`
# - `total_charges`
# 
# A variável `churn` foi utilizada para segmentar os clientes em dois grupos.
# 
# ## 2. População analisada
# 
# | Grupo | Clientes | Percentual |
# |---|---:|---:|
# | Sem cancelamento — No | 5.174 | 73,4630% |
# | Com cancelamento — Yes | 1.869 | 26,5370% |
# | Total | 7.043 | 100,0000% |
# 
# Todos os registros provenientes do DataFrame analítico foram preservados.
# 
# ## 3. Metodologia
# 
# A análise considerou as seguintes medidas estatísticas por grupo.
# 
# - Média aritmética.
# - Mediana.
# - Desvio padrão amostral.
# - Valores mínimos e máximos.
# - Primeiro e terceiro quartis.
# - Intervalo interquartil.
# - Coeficiente de variação.
# - Assimetria.
# - Diferenças entre médias e medianas.
# - Diferenças percentuais.
# - Reconciliação das médias ponderadas.
# 
# O grupo sem cancelamento foi utilizado como referência para o cálculo das diferenças.
# 
# **Diferença entre grupos**
# 
# `Valor do grupo Yes − Valor do grupo No`
# 
# **Diferença percentual**
# 
# `((Valor Yes − Valor No) / Valor No) × 100`
# 
# Foram utilizados boxplots comparativos e histogramas com frequências relativas normalizadas separadamente para cada grupo, considerando o desbalanceamento da variável alvo.
# 
# ## 4. Comparação das médias
# 
# | Variável | Sem churn | Com churn | Diferença | Variação |
# |---|---:|---:|---:|---:|
# | Tenure | 37,5700 | 17,9791 | -19,5908 | -52,1449% |
# | Monthly Charges | 61,2651 | 74,4413 | +13,1762 | +21,5069% |
# | Total Charges | 2.549,9114 | 1.531,7961 | -1.018,1153 | -39,9275% |
# 
# ## 5. Comparação das medianas
# 
# | Variável | Sem churn | Com churn | Diferença | Variação |
# |---|---:|---:|---:|---:|
# | Tenure | 38,0000 | 10,0000 | -28,0000 | -73,6842% |
# | Monthly Charges | 64,4250 | 79,6500 | +15,2250 | +23,6321% |
# | Total Charges | 1.679,5250 | 703,5500 | -975,9750 | -58,1102% |
# 
# As diferenças foram calculadas antes do arredondamento dos resultados apresentados.
# 
# ## 6. Comparação das medidas de dispersão e posição
# 
# | Variável | Churn | Desvio padrão | Q1 | Q3 | IQR |
# |---|---|---:|---:|---:|---:|
# | Tenure | No | 24,1138 | 15,00 | 61,00 | 46,00 |
# | Tenure | Yes | 19,5311 | 2,00 | 29,00 | 27,00 |
# | Monthly Charges | No | 31,0926 | 25,10 | 88,40 | 63,30 |
# | Monthly Charges | Yes | 24,6661 | 56,15 | 94,20 | 38,05 |
# | Total Charges | No | 2.329,9542 | 572,90 | 4.262,85 | 3.689,95 |
# | Total Charges | Yes | 1.890,8230 | 134,50 | 2.331,30 | 2.196,80 |
# 
# ## 7. Interpretação dos resultados
# 
# ### 7.1. Tempo de permanência — Tenure
# 
# Os clientes que cancelaram apresentaram tempo médio de permanência de 17,98 meses, enquanto os clientes sem cancelamento apresentaram média de 37,57 meses.
# 
# A diferença observada corresponde a uma permanência média 52,14% inferior no grupo com cancelamento.
# 
# A mediana apresentou diferença de 28 meses entre os grupos.
# 
# - Sem cancelamento — 38 meses.
# - Com cancelamento — 10 meses.
# 
# Os quartis do grupo com cancelamento apresentaram os seguintes resultados.
# 
# - Primeiro quartil de 2 meses.
# - Mediana de 10 meses.
# - Terceiro quartil de 29 meses.
# 
# O histograma apresentou concentração de clientes com cancelamento nos primeiros meses de relacionamento.
# 
# Esses resultados justificam uma investigação mais detalhada das taxas de churn por faixas de permanência e das características dos clientes recentes.
# 
# Como os clientes ativos ainda podem permanecer na empresa por períodos adicionais, o tempo observado nesse grupo pode representar uma duração incompleta do relacionamento.
# 
# ### 7.2. Cobranças mensais — Monthly Charges
# 
# Os clientes com cancelamento apresentaram cobrança mensal média de 74,44, enquanto os clientes sem cancelamento apresentaram média de 61,27.
# 
# A diferença observada corresponde a uma cobrança mensal média 21,51% superior no grupo com cancelamento.
# 
# A mediana também apresentou comportamento semelhante, com diferença percentual de 23,63%.
# 
# Os 50% centrais das observações apresentaram os seguintes intervalos.
# 
# | Grupo | Primeiro quartil | Terceiro quartil |
# |---|---:|---:|
# | Sem cancelamento | 25,10 | 88,40 |
# | Com cancelamento | 56,15 | 94,20 |
# 
# A distribuição das cobranças mensais entre os clientes que cancelaram apresenta valores centrais mais elevados.
# 
# Essa característica poderá estar associada a diferentes fatores.
# 
# - Tipo de serviço de internet.
# - Quantidade de serviços contratados.
# - Modalidade contratual.
# - Composição dos pacotes.
# - Percepção de custo-benefício.
# 
# A análise atual não permite estabelecer uma relação causal entre cobrança mensal e cancelamento.
# 
# ### 7.3. Cobranças acumuladas — Total Charges
# 
# Os clientes com cancelamento apresentaram cobranças acumuladas médias de 1.531,80, enquanto os clientes sem cancelamento apresentaram média de 2.549,91.
# 
# A diferença corresponde a um valor médio acumulado 39,93% inferior no grupo com cancelamento.
# 
# A diferença entre as medianas foi ainda mais elevada, atingindo 58,11%.
# 
# A interpretação dessa variável requer atenção à sua relação com o tempo de permanência e as cobranças mensais.
# 
# Clientes com menor tempo de relacionamento possuem menos períodos disponíveis para acumular cobranças.
# 
# Essa relação deverá ser investigada posteriormente por meio de análises de correlação, segmentação e avaliação de redundância entre atributos.
# 
# ## 8. Investigação de outliers por grupo
# 
# A análise univariada da população completa não identificou outliers pelo método de Tukey.
# 
# Entretanto, a segmentação por churn modifica as distribuições e os respectivos limites interquartis.
# 
# Para o tempo de permanência dos clientes com cancelamento, foram observados os seguintes parâmetros.
# 
# | Indicador | Resultado |
# |---|---:|
# | Primeiro quartil | 2 meses |
# | Terceiro quartil | 29 meses |
# | IQR | 27 meses |
# | Multiplicador | 1,5 |
# | Limite inferior | -38,5 meses |
# | Limite superior | 69,5 meses |
# 
# Observações superiores a 69,5 meses são classificadas como potenciais outliers dentro desse grupo.
# 
# Esses registros representam clientes com longos períodos de relacionamento que posteriormente cancelaram seus serviços.
# 
# Como apresentam valores plausíveis dentro do domínio de negócio, os registros foram preservados.
# 
# ## 9. Reconciliação estatística
# 
# As médias ponderadas dos grupos foram comparadas com as médias gerais da população analisada.
# 
# | Variável | Média geral | Média ponderada | Reconciliação |
# |---|---:|---:|---|
# | Tenure | 32,3711 | 32,3711 | Aprovada |
# | Monthly Charges | 64,7617 | 64,7617 | Aprovada |
# | Total Charges | 2.279,7343 | 2.279,7343 | Aprovada |
# 
# Os resultados confirmaram a consistência das médias e das contagens após a segmentação por churn.
# 
# ## 10. Implicações de negócio
# 
# Os resultados permitem formular oportunidades para investigação e experimentação.
# 
# ### Retenção de clientes recentes
# 
# Avaliar iniciativas de acompanhamento durante os primeiros meses de relacionamento, incluindo a experiência de instalação, ativação e utilização dos serviços.
# 
# ### Estratégias comerciais
# 
# Investigar a relação entre cobrança mensal, serviços contratados, modalidades contratuais e comportamento de cancelamento.
# 
# ### Gestão do relacionamento
# 
# Avaliar estratégias de retenção considerando o estágio de relacionamento do cliente com a empresa.
# 
# ### Análise financeira
# 
# Investigar o valor das cobranças mensais associado aos clientes que cancelaram e desenvolver cenários de retenção com premissas explícitas.
# 
# A efetividade dessas iniciativas deverá ser avaliada posteriormente por meio de experimentos ou métodos adequados de avaliação de impacto.
# 
# ## 11. Implicações para a modelagem preditiva
# 
# As três variáveis numéricas apresentam diferenças descritivas entre os grupos e deverão ser avaliadas como candidatas à modelagem preditiva.
# 
# As próximas etapas deverão considerar:
# 
# - Associação entre as variáveis numéricas.
# - Relações não lineares.
# - Redundância entre atributos.
# - Multicolinearidade.
# - Criação de faixas de permanência.
# - Criação de faixas de cobrança mensal.
# - Interações entre tempo de permanência e serviços contratados.
# - Disponibilidade temporal dos atributos no momento da previsão.
# - Prevenção de vazamento de dados.
# 
# A capacidade preditiva deverá ser avaliada utilizando dados de validação independentes do ajuste dos modelos.
# 
# ## 12. Limitações metodológicas
# 
# A análise realizada possui caráter descritivo e exploratório.
# 
# As diferenças observadas ainda não foram submetidas aos testes de hipóteses e às medidas de tamanho de efeito planejadas.
# 
# Os histogramas apresentam a distribuição das variáveis dentro de cada grupo de churn.
# 
# Essas distribuições não representam diretamente as taxas de cancelamento por faixa de permanência ou cobrança.
# 
# Além disso, os resultados observados podem ser influenciados por outras características dos clientes e dos serviços contratados.
# 
# A interpretação deverá considerar essas limitações antes da formulação de conclusões causais ou recomendações definitivas.
# 
# ## 13. Validação da análise
# 
# | Indicador | Resultado |
# |---|---:|
# | Clientes analisados | 7.043 |
# | Variáveis numéricas | 3 |
# | Grupos comparados | 2 |
# | Painéis gerados | 3 |
# | Gráficos gerados | 6 |
# | Validações realizadas | 20 |
# | Validações aprovadas | 20 |
# | Validações reprovadas | 0 |
# | DataFrame preservado | Sim |
# | Status | SUCCESS |
# 
# ## 14. Conclusão
# 
# Os clientes com cancelamento apresentaram, em média, menor tempo de permanência, maiores cobranças mensais e menores cobranças acumuladas.
# 
# As diferenças identificadas justificam o aprofundamento das investigações sobre os fatores associados ao churn.
# 
# Todos os registros foram preservados para as próximas etapas da análise exploratória.
# 
# ---
# 
# # EN | Interpretation of Numerical Bivariate Analysis
# 
# ## 1. Objective
# 
# Investigate differences in numerical variable distributions between churned and non-churned customers, identifying exploratory associations that may contribute to understanding customer churn and developing retention strategies.
# 
# The following variables were analyzed.
# 
# - `tenure`
# - `monthly_charges`
# - `total_charges`
# 
# The `churn` variable was used to segment customers into two groups.
# 
# ## 2. Analyzed population
# 
# | Group | Customers | Percentage |
# |---|---:|---:|
# | Non-churned — No | 5,174 | 73.4630% |
# | Churned — Yes | 1,869 | 26.5370% |
# | Total | 7,043 | 100.0000% |
# 
# All records from the analytical DataFrame were retained.
# 
# ## 3. Methodology
# 
# The analysis considered the following statistical measures for each group.
# 
# - Arithmetic mean.
# - Median.
# - Sample standard deviation.
# - Minimum and maximum values.
# - First and third quartiles.
# - Interquartile range.
# - Coefficient of variation.
# - Skewness.
# - Differences between means and medians.
# - Percentage differences.
# - Weighted mean reconciliation.
# 
# The non-churned group was used as the reference for calculating differences.
# 
# **Difference between groups**
# 
# `Churned group value − Non-churned group value`
# 
# **Percentage difference**
# 
# `((Churned value − Non-churned value) / Non-churned value) × 100`
# 
# Comparative boxplots and histograms with relative frequencies normalized separately for each group were used to account for target class imbalance.
# 
# ## 4. Mean comparison
# 
# | Variable | Non-churned | Churned | Difference | Change |
# |---|---:|---:|---:|---:|
# | Tenure | 37.5700 | 17.9791 | -19.5908 | -52.1449% |
# | Monthly Charges | 61.2651 | 74.4413 | +13.1762 | +21.5069% |
# | Total Charges | 2,549.9114 | 1,531.7961 | -1,018.1153 | -39.9275% |
# 
# ## 5. Median comparison
# 
# | Variable | Non-churned | Churned | Difference | Change |
# |---|---:|---:|---:|---:|
# | Tenure | 38.0000 | 10.0000 | -28.0000 | -73.6842% |
# | Monthly Charges | 64.4250 | 79.6500 | +15.2250 | +23.6321% |
# | Total Charges | 1,679.5250 | 703.5500 | -975.9750 | -58.1102% |
# 
# Differences were calculated before rounding the displayed results.
# 
# ## 6. Comparison of dispersion and position measures
# 
# | Variable | Churn | Standard deviation | Q1 | Q3 | IQR |
# |---|---|---:|---:|---:|---:|
# | Tenure | No | 24.1138 | 15.00 | 61.00 | 46.00 |
# | Tenure | Yes | 19.5311 | 2.00 | 29.00 | 27.00 |
# | Monthly Charges | No | 31.0926 | 25.10 | 88.40 | 63.30 |
# | Monthly Charges | Yes | 24.6661 | 56.15 | 94.20 | 38.05 |
# | Total Charges | No | 2,329.9542 | 572.90 | 4,262.85 | 3,689.95 |
# | Total Charges | Yes | 1,890.8230 | 134.50 | 2,331.30 | 2,196.80 |
# 
# ## 7. Interpretation of results
# 
# ### 7.1. Customer tenure
# 
# Churned customers exhibited an average tenure of 17.98 months, compared with 37.57 months among non-churned customers.
# 
# The observed difference corresponds to a 52.14% lower average tenure among churned customers.
# 
# The median difference between groups was 28 months.
# 
# - Non-churned customers — 38 months.
# - Churned customers — 10 months.
# 
# The following quartiles were observed for churned customers.
# 
# - First quartile of 2 months.
# - Median of 10 months.
# - Third quartile of 29 months.
# 
# The histogram showed a concentration of churned customers during the early months of their relationship with the company.
# 
# These findings support further investigation of churn rates across tenure segments and the characteristics of recently acquired customers.
# 
# Since active customers may remain with the company for additional periods, their observed tenure may represent an incomplete relationship duration.
# 
# ### 7.2. Monthly charges
# 
# Churned customers exhibited average monthly charges of 74.44, compared with 61.27 among non-churned customers.
# 
# The observed difference corresponds to 21.51% higher average monthly charges among churned customers.
# 
# The median also presented a similar pattern, with a percentage difference of 23.63%.
# 
# The middle 50% of observations presented the following intervals.
# 
# | Group | First quartile | Third quartile |
# |---|---:|---:|
# | Non-churned | 25.10 | 88.40 |
# | Churned | 56.15 | 94.20 |
# 
# The distribution of monthly charges among churned customers exhibited higher central values.
# 
# This characteristic may be associated with several factors.
# 
# - Internet service type.
# - Number of subscribed services.
# - Contract type.
# - Service package composition.
# - Perceived value for money.
# 
# The current analysis does not establish a causal relationship between monthly charges and churn.
# 
# ### 7.3. Total charges
# 
# Churned customers exhibited average total charges of 1,531.80, compared with 2,549.91 among non-churned customers.
# 
# The observed difference corresponds to 39.93% lower average accumulated charges among churned customers.
# 
# The difference between medians was even greater, reaching 58.11%.
# 
# Interpreting this variable requires consideration of its relationship with customer tenure and monthly charges.
# 
# Customers with shorter relationships have fewer billing periods available to accumulate charges.
# 
# This relationship should be investigated through correlation analysis, segmentation and feature redundancy assessment.
# 
# ## 8. Within-group outlier investigation
# 
# The univariate analysis of the entire customer base identified no outliers using Tukey's method.
# 
# However, segmentation by churn changes the distributions and their corresponding interquartile fences.
# 
# The following parameters were observed for tenure among churned customers.
# 
# | Metric | Result |
# |---|---:|
# | First quartile | 2 months |
# | Third quartile | 29 months |
# | IQR | 27 months |
# | Multiplier | 1.5 |
# | Lower fence | -38.5 months |
# | Upper fence | 69.5 months |
# 
# Observations above 69.5 months are classified as potential outliers within this group.
# 
# These records represent customers with long relationships who subsequently canceled their services.
# 
# Since these observations are plausible within the business domain, they were retained.
# 
# ## 9. Statistical reconciliation
# 
# Weighted group means were compared with the overall population means.
# 
# | Variable | Overall mean | Weighted mean | Reconciliation |
# |---|---:|---:|---|
# | Tenure | 32.3711 | 32.3711 | Passed |
# | Monthly Charges | 64.7617 | 64.7617 | Passed |
# | Total Charges | 2,279.7343 | 2,279.7343 | Passed |
# 
# The results confirmed the consistency of means and record counts after segmentation by churn.
# 
# ## 10. Business implications
# 
# The results support the development of opportunities for further investigation and experimentation.
# 
# ### Early customer retention
# 
# Evaluate onboarding initiatives during the first months of the customer relationship, including installation, activation and initial service experience.
# 
# ### Commercial strategies
# 
# Investigate the relationship between monthly charges, subscribed services, contract types and churn behavior.
# 
# ### Customer relationship management
# 
# Evaluate retention strategies according to the customer's relationship stage.
# 
# ### Financial analysis
# 
# Investigate monthly charges associated with churned customers and develop retention scenarios based on explicit assumptions.
# 
# The effectiveness of these initiatives should subsequently be assessed through experiments or appropriate impact evaluation methods.
# 
# ## 11. Implications for predictive modeling
# 
# All three numerical variables exhibit descriptive differences between groups and should be evaluated as potential predictive features.
# 
# Subsequent stages should consider:
# 
# - Association between numerical variables.
# - Nonlinear relationships.
# - Feature redundancy.
# - Multicollinearity.
# - Tenure segmentation.
# - Monthly charge segmentation.
# - Interactions between tenure and subscribed services.
# - Feature availability at prediction time.
# - Data leakage prevention.
# 
# Predictive performance should be evaluated using validation data independent of model fitting.
# 
# ## 12. Methodological limitations
# 
# The current analysis is descriptive and exploratory.
# 
# The observed differences have not yet been subjected to the planned hypothesis tests and effect size measures.
# 
# The histograms display the distribution of variables within each churn group.
# 
# These distributions do not directly represent churn rates across tenure or billing segments.
# 
# The observed results may also be influenced by other customer characteristics and subscribed services.
# 
# These limitations should be considered before drawing causal conclusions or making definitive business recommendations.
# 
# ## 13. Analysis validation
# 
# | Metric | Result |
# |---|---:|
# | Customers analyzed | 7,043 |
# | Numerical variables | 3 |
# | Compared groups | 2 |
# | Generated panels | 3 |
# | Generated charts | 6 |
# | Total validations | 20 |
# | Passed validations | 20 |
# | Failed validations | 0 |
# | DataFrame preserved | Yes |
# | Status | SUCCESS |
# 
# ## 14. Conclusion
# 
# Churned customers exhibited shorter average tenure, higher monthly charges and lower accumulated charges.
# 
# The observed differences support further investigation of factors associated with customer churn.
# 
# All records were retained for subsequent exploratory analysis.
# 
# ---


# CELL ********************

# ======================================================================
# 18. Análise bivariada do perfil demográfico por churn
# 18. Bivariate analysis of demographic profiles by churn
# ======================================================================

# ----------------------------------------------------------------------
# 1. Validar os pré-requisitos
# 1. Validate prerequisites
# ----------------------------------------------------------------------

demographic_analysis_completed = False

required_objects = [
    "df_eda",
    "business_key",
    "target_column",
    "expected_rows",
    "project_colors",
    "decimal_places"
]

missing_objects = [
    name for name in required_objects
    if name not in globals()
]

if missing_objects:
    raise RuntimeError(
        f"Objetos ausentes / Missing objects: {missing_objects}"
    )

if not globals().get("numerical_bivariate_completed", False):
    raise RuntimeError(
        "Análise bivariada numérica não concluída / "
        "Numerical bivariate analysis not completed"
    )

# ----------------------------------------------------------------------
# 2. Importar recursos gráficos
# 2. Import visualization resources
# ----------------------------------------------------------------------

from matplotlib.patches import Patch
from matplotlib.lines import Line2D
from matplotlib.ticker import PercentFormatter

# ----------------------------------------------------------------------
# 3. Configurar as variáveis demográficas
# 3. Configure demographic variables
# ----------------------------------------------------------------------

demographic_columns = [
    "gender",
    "senior_citizen",
    "partner",
    "dependents"
]

demographic_config = {

    "gender": {
        "title_pt": "Gênero",
        "title_en": "Gender",
        "reference": "Female",
        "comparison": "Male",
        "labels": {
            "Female": "Feminino | Female",
            "Male": "Masculino | Male"
        }
    },

    "senior_citizen": {
        "title_pt": "Cliente idoso",
        "title_en": "Senior Citizen",
        "reference": "0",
        "comparison": "1",
        "labels": {
            "0": "Não | No",
            "1": "Sim | Yes"
        }
    },

    "partner": {
        "title_pt": "Possui parceiro",
        "title_en": "Partner",
        "reference": "No",
        "comparison": "Yes",
        "labels": {
            "No": "Não | No",
            "Yes": "Sim | Yes"
        }
    },

    "dependents": {
        "title_pt": "Possui dependentes",
        "title_en": "Dependents",
        "reference": "No",
        "comparison": "Yes",
        "labels": {
            "No": "Não | No",
            "Yes": "Sim | Yes"
        }
    }
}

demographic_expected_churn_yes = 1869
demographic_expected_churn_no = 5174

# ----------------------------------------------------------------------
# 4. Preparar o DataFrame de análise
# 4. Prepare the analytical DataFrame
# ----------------------------------------------------------------------

demographic_original_snapshot = df_eda.copy(deep=True)

demographic_required_columns = (
    [business_key, target_column]
    + demographic_columns
)

demographic_missing_columns = [
    column
    for column in demographic_required_columns
    if column not in df_eda.columns
]

if demographic_missing_columns:

    raise ValueError(
        "Colunas ausentes / Missing columns: "
        f"{demographic_missing_columns}"
    )

df_demographic = df_eda[
    demographic_required_columns
].copy(deep=True)

if df_demographic.isna().any().any():

    raise ValueError(
        "Valores ausentes encontrados / Missing values found"
    )

if not df_demographic[target_column].isin(
    ["No", "Yes"]
).all():

    raise ValueError(
        "Valores inválidos de churn / Invalid churn values"
    )

# Padronizar as categorias para comparação
# Standardize categories for comparison

for column in demographic_columns:

    df_demographic[column] = (
        df_demographic[column]
        .astype("string")
        .str.strip()
    )

    observed_categories = set(
        df_demographic[column].unique()
    )

    expected_categories = set(
        demographic_config[column]["labels"].keys()
    )

    if observed_categories != expected_categories:

        raise ValueError(
            f"Categorias inesperadas / Unexpected categories: "
            f"{column} - {observed_categories}"
        )

# ----------------------------------------------------------------------
# 5. Criar o indicador binário de churn
# 5. Create the binary churn indicator
# ----------------------------------------------------------------------

df_demographic["churn_flag"] = (
    df_demographic[target_column]
    .eq("Yes")
    .astype("int8")
)

demographic_total_customers = len(df_demographic)

demographic_total_churned = int(
    df_demographic["churn_flag"].sum()
)

demographic_total_retained = (
    demographic_total_customers
    - demographic_total_churned
)

demographic_overall_churn_rate = float(
    df_demographic["churn_flag"].mean() * 100
)

demographic_overall_retention_rate = (
    100 - demographic_overall_churn_rate
)

# ----------------------------------------------------------------------
# 6. Calcular os indicadores por categoria
# 6. Calculate category-level metrics
# ----------------------------------------------------------------------

demographic_segment_records = []

for column in demographic_columns:

    config = demographic_config[column]

    grouped_data = (
        df_demographic
        .groupby(
            column,
            observed=True,
            sort=False
        )
        .agg(
            customer_count=(business_key, "size"),
            churned_customers=("churn_flag", "sum"),
            churn_proportion=("churn_flag", "mean")
        )
        .reset_index()
    )

    for _, row in grouped_data.iterrows():

        category = str(row[column])

        customer_count = int(
            row["customer_count"]
        )

        churned_customers = int(
            row["churned_customers"]
        )

        retained_customers = (
            customer_count - churned_customers
        )

        churn_rate_pct = float(
            row["churn_proportion"] * 100
        )

        retention_rate_pct = (
            100 - churn_rate_pct
        )

        customer_share_pct = (
            customer_count
            / demographic_total_customers
            * 100
        )

        churn_contribution_pct = (
            churned_customers
            / demographic_total_churned
            * 100
        )

        difference_overall_pp = (
            churn_rate_pct
            - demographic_overall_churn_rate
        )

        ratio_overall = (
            churn_rate_pct
            / demographic_overall_churn_rate
        )

        category_role = (
            "Reference"
            if category == config["reference"]
            else "Comparison"
        )

        demographic_segment_records.append({

            "variable": column,

            "category": category,

            "category_label": config["labels"][category],

            "category_role": category_role,

            "customer_count": customer_count,

            "customer_share_pct": customer_share_pct,

            "retained_customers": retained_customers,

            "churned_customers": churned_customers,

            "churn_rate_pct": churn_rate_pct,

            "retention_rate_pct": retention_rate_pct,

            "churn_contribution_pct":
                churn_contribution_pct,

            "difference_overall_pp":
                difference_overall_pp,

            "ratio_overall": ratio_overall
        })

demographic_churn_summary = pd.DataFrame(
    demographic_segment_records
)

# ----------------------------------------------------------------------
# 7. Comparar os grupos de referência
# 7. Compare reference groups
# ----------------------------------------------------------------------

demographic_comparison_records = []

for column in demographic_columns:

    config = demographic_config[column]

    variable_data = (
        demographic_churn_summary[
            demographic_churn_summary["variable"]
            == column
        ]
        .set_index("category")
    )

    reference_category = config["reference"]

    comparison_category = config["comparison"]

    reference_rate = float(
        variable_data.loc[
            reference_category,
            "churn_rate_pct"
        ]
    )

    comparison_rate = float(
        variable_data.loc[
            comparison_category,
            "churn_rate_pct"
        ]
    )

    reference_count = int(
        variable_data.loc[
            reference_category,
            "customer_count"
        ]
    )

    comparison_count = int(
        variable_data.loc[
            comparison_category,
            "customer_count"
        ]
    )

    # Diferença em pontos percentuais
    # Percentage-point difference

    difference_pp = (
        comparison_rate - reference_rate
    )

    # Razão entre proporções observadas
    # Observed proportion ratio

    proportion_ratio = (
        comparison_rate / reference_rate
        if reference_rate > 0
        else np.nan
    )

    # Diferença percentual relativa
    # Relative percentage difference

    relative_difference_pct = (
        (proportion_ratio - 1) * 100
        if np.isfinite(proportion_ratio)
        else np.nan
    )

    # Direção da associação descritiva
    # Direction of descriptive association

    if np.isclose(
        difference_pp,
        0,
        atol=1e-10,
        rtol=0
    ):

        comparison_direction = "Equal"

    elif difference_pp > 0:

        comparison_direction = "Higher"

    else:

        comparison_direction = "Lower"

    demographic_comparison_records.append({

        "variable": column,

        "reference_category": reference_category,

        "comparison_category": comparison_category,

        "reference_count": reference_count,

        "comparison_count": comparison_count,

        "reference_churn_pct": reference_rate,

        "comparison_churn_pct": comparison_rate,

        "difference_pp": difference_pp,

        "absolute_difference_pp": abs(difference_pp),

        "proportion_ratio": proportion_ratio,

        "relative_difference_pct":
            relative_difference_pct,

        "direction": comparison_direction
    })

demographic_churn_comparison = pd.DataFrame(
    demographic_comparison_records
)

# ----------------------------------------------------------------------
# 8. Construir o ranking das diferenças observadas
# 8. Build the ranking of observed differences
# ----------------------------------------------------------------------

demographic_difference_ranking = (
    demographic_churn_comparison
    .sort_values(
        "absolute_difference_pp",
        ascending=False
    )
    .reset_index(drop=True)
)

demographic_difference_ranking.insert(
    0,
    "rank",
    range(
        1,
        len(demographic_difference_ranking) + 1
    )
)

# ----------------------------------------------------------------------
# 9. Reconciliar os resultados
# 9. Reconcile results
# ----------------------------------------------------------------------

demographic_reconciliation_records = []

for column in demographic_columns:

    variable_data = demographic_churn_summary[
        demographic_churn_summary["variable"]
        == column
    ]

    reconciled_customers = int(
        variable_data["customer_count"].sum()
    )

    reconciled_churned = int(
        variable_data["churned_customers"].sum()
    )

    reconciled_retained = int(
        variable_data["retained_customers"].sum()
    )

    weighted_churn_rate = float(
        np.average(
            variable_data["churn_rate_pct"],
            weights=variable_data["customer_count"]
        )
    )

    total_customer_share = float(
        variable_data["customer_share_pct"].sum()
    )

    total_churn_contribution = float(
        variable_data["churn_contribution_pct"].sum()
    )

    demographic_reconciliation_records.append({

        "variable": column,

        "customer_count": reconciled_customers,

        "churned_customers": reconciled_churned,

        "retained_customers": reconciled_retained,

        "weighted_churn_pct": weighted_churn_rate,

        "overall_churn_pct":
            demographic_overall_churn_rate,

        "difference_pp": (
            weighted_churn_rate
            - demographic_overall_churn_rate
        ),

        "customer_share_pct": total_customer_share,

        "churn_contribution_pct":
            total_churn_contribution,

        "rate_matches": bool(
            np.isclose(
                weighted_churn_rate,
                demographic_overall_churn_rate,
                atol=1e-8,
                rtol=0
            )
        )
    })

demographic_reconciliation = pd.DataFrame(
    demographic_reconciliation_records
)

# ----------------------------------------------------------------------
# 10. Validar a consistência dos resultados
# 10. Validate result consistency
# ----------------------------------------------------------------------

demographic_validations = {

    "expected_customer_count": (
        demographic_total_customers == expected_rows
    ),

    "unique_customer_ids": (
        df_demographic[business_key].is_unique
    ),

    "no_missing_values": (
        not df_demographic.isna().any().any()
    ),

    "expected_churned_customers": (
        demographic_total_churned
        == demographic_expected_churn_yes
    ),

    "expected_retained_customers": (
        demographic_total_retained
        == demographic_expected_churn_no
    ),

    "valid_binary_indicator": (
        df_demographic["churn_flag"]
        .isin([0, 1]).all()
    ),

    "expected_demographic_variables": (
        demographic_churn_summary["variable"]
        .nunique() == 4
    ),

    "expected_segment_count": (
        len(demographic_churn_summary) == 8
    ),

    "expected_comparison_count": (
        len(demographic_churn_comparison) == 4
    ),

    "no_duplicate_segments": (
        not demographic_churn_summary.duplicated(
            subset=["variable", "category"]
        ).any()
    ),

    "positive_segment_sizes": (
        demographic_churn_summary["customer_count"]
        .gt(0).all()
    ),

    "valid_churn_rates": (
        demographic_churn_summary["churn_rate_pct"]
        .between(0, 100).all()
    ),

    "valid_retention_rates": (
        demographic_churn_summary["retention_rate_pct"]
        .between(0, 100).all()
    ),

    "complementary_rates": np.allclose(
        demographic_churn_summary["churn_rate_pct"]
        + demographic_churn_summary["retention_rate_pct"],
        100.0
    ),

    "segment_count_consistency": (
        (
            demographic_churn_summary[
                "churned_customers"
            ]
            + demographic_churn_summary[
                "retained_customers"
            ]
        )
        == demographic_churn_summary["customer_count"]
    ).all(),

    "customer_reconciliation": (
        demographic_reconciliation["customer_count"]
        .eq(expected_rows).all()
    ),

    "churn_reconciliation": (
        demographic_reconciliation["churned_customers"]
        .eq(demographic_expected_churn_yes).all()
    ),

    "retention_reconciliation": (
        demographic_reconciliation["retained_customers"]
        .eq(demographic_expected_churn_no).all()
    ),

    "weighted_rate_reconciliation": (
        demographic_reconciliation["rate_matches"]
        .all()
    ),

    "customer_share_reconciliation": np.allclose(
        demographic_reconciliation["customer_share_pct"],
        100.0
    ),

    "churn_contribution_reconciliation": np.allclose(
        demographic_reconciliation[
            "churn_contribution_pct"
        ],
        100.0
    ),

    "valid_proportion_ratios": (
        np.isfinite(
            demographic_churn_comparison[
                "proportion_ratio"
            ]
        ).all()
        and demographic_churn_comparison[
            "proportion_ratio"
        ].ge(0).all()
    ),

    "percentage_point_consistency": np.allclose(
        demographic_churn_comparison["difference_pp"],
        demographic_churn_comparison[
            "comparison_churn_pct"
        ]
        - demographic_churn_comparison[
            "reference_churn_pct"
        ]
    ),

    "original_dataframe_preserved": (
        df_eda.equals(demographic_original_snapshot)
    )
}

failed_demographic_validations = [
    rule
    for rule, passed in demographic_validations.items()
    if not bool(passed)
]

total_demographic_validations = len(
    demographic_validations
)

passed_demographic_validations = (
    total_demographic_validations
    - len(failed_demographic_validations)
)

if failed_demographic_validations:

    raise ValueError(
        "Falha nas validações / Validation failure: "
        f"{failed_demographic_validations}"
    )

# ----------------------------------------------------------------------
# 11. Apresentar as tabelas analíticas
# 11. Display analytical tables
# ----------------------------------------------------------------------

print("=" * 75)
print("Perfil demográfico e churn / Demographic profile and churn")
print("=" * 75)

print("\n01. Indicadores por segmento / Segment metrics")

demographic_segment_report = (
    demographic_churn_summary[
        [
            "variable",
            "category",
            "customer_count",
            "retained_customers",
            "churned_customers",
            "churn_rate_pct",
            "retention_rate_pct",
            "difference_overall_pp"
        ]
    ]
    .round(decimal_places)
)

display(demographic_segment_report)

print("\n02. Comparação entre grupos / Group comparison")

demographic_comparison_report = (
    demographic_churn_comparison[
        [
            "variable",
            "reference_category",
            "comparison_category",
            "reference_churn_pct",
            "comparison_churn_pct",
            "difference_pp",
            "proportion_ratio",
            "relative_difference_pct"
        ]
    ]
    .round(decimal_places)
)

display(demographic_comparison_report)

print(
    "\n03. Participação nos cancelamentos / "
    "Share of churned customers"
)

display(
    demographic_churn_summary[
        [
            "variable",
            "category",
            "customer_count",
            "customer_share_pct",
            "churned_customers",
            "churn_contribution_pct"
        ]
    ].round(decimal_places)
)

print(
    "\n04. Ranking das diferenças observadas / "
    "Observed difference ranking"
)

display(
    demographic_difference_ranking[
        [
            "rank",
            "variable",
            "difference_pp",
            "absolute_difference_pp",
            "proportion_ratio"
        ]
    ].round(decimal_places)
)

print("\n05. Reconciliação / Reconciliation")

display(
    demographic_reconciliation.round(decimal_places)
)

# ----------------------------------------------------------------------
# 12. Construir o painel demográfico
# 12. Build the demographic dashboard
# ----------------------------------------------------------------------

demographic_charts_generated = 0

fig, axes = plt.subplots(
    2,
    2,
    figsize=(15, 9)
)

fig.patch.set_facecolor(
    project_colors["background"]
)

fig.subplots_adjust(
    left=0.17,
    right=0.96,
    top=0.82,
    bottom=0.19,
    hspace=0.65,
    wspace=0.65
)

fig.suptitle(
    "Taxa de churn por perfil demográfico | "
    "Churn Rate by Demographic Profile",
    fontsize=16,
    fontweight="bold",
    color="#203040",
    y=0.96
)

fig.text(
    0.5,
    0.89,
    (
        f"N = {demographic_total_customers:,}"
        f"     |     Churn geral / Overall churn = "
        f"{demographic_overall_churn_rate:.2f}%"
    ),
    ha="center",
    fontsize=11,
    color=project_colors["neutral"]
)

# Utilizar a mesma escala nos quatro gráficos
# Use the same scale across all four charts

demographic_max_rate = float(
    demographic_churn_summary["churn_rate_pct"].max()
)

demographic_axis_limit = min(
    100,
    max(
        50,
        np.ceil((demographic_max_rate + 10) / 10) * 10
    )
)

for ax, column in zip(
    axes.flatten(),
    demographic_columns
):

    config = demographic_config[column]

    category_order = [
        config["reference"],
        config["comparison"]
    ]

    plot_data = (
        demographic_churn_summary[
            demographic_churn_summary["variable"]
            == column
        ]
        .set_index("category")
        .loc[category_order]
        .reset_index()
    )

    bar_colors = [
        project_colors["negative"]
        if rate > demographic_overall_churn_rate
        else project_colors["primary"]
        for rate in plot_data["churn_rate_pct"]
    ]

    bars = ax.barh(
        plot_data["category_label"],
        plot_data["churn_rate_pct"],
        color=bar_colors,
        height=0.52
    )

    ax.invert_yaxis()

    # Linha de referência da taxa geral
    # Overall churn rate reference line

    ax.axvline(
        demographic_overall_churn_rate,
        color="#252525",
        linestyle="--",
        linewidth=1.6,
        zorder=3
    )

    # Inserir os percentuais nas barras
    # Add percentage labels to bars

    for bar, row in zip(
        bars,
        plot_data.itertuples()
    ):

        ax.text(
            bar.get_width() + 0.8,
            bar.get_y() + bar.get_height() / 2,
            f"{row.churn_rate_pct:.2f}%",
            va="center",
            ha="left",
            fontsize=10,
            fontweight="bold",
            color="#203040"
        )

    ax.set_title(
        f"{config['title_pt']} | {config['title_en']}",
        fontsize=12,
        fontweight="bold",
        color="#203040",
        pad=14
    )

    ax.set_xlim(
        0,
        demographic_axis_limit
    )

    ax.xaxis.set_major_formatter(
        PercentFormatter(
            xmax=100,
            decimals=0
        )
    )

    ax.tick_params(
        axis="both",
        labelsize=9
    )

    ax.set_ylabel("")

    ax.set_xlabel(
        "Taxa de churn | Churn rate",
        fontsize=9,
        labelpad=7
    )

    ax.grid(
        axis="x",
        linestyle="--",
        linewidth=0.7,
        alpha=0.35
    )

    ax.grid(
        axis="y",
        visible=False
    )

    ax.set_axisbelow(True)

    sns.despine(
        ax=ax,
        top=True,
        right=True,
        left=True
    )

    demographic_charts_generated += 1

# Legenda compartilhada
# Shared legend

demographic_legend = [

    Patch(
        facecolor=project_colors["primary"],
        label="Até a taxa geral | At or below overall rate"
    ),

    Patch(
        facecolor=project_colors["negative"],
        label="Acima da taxa geral | Above overall rate"
    ),

    Line2D(
        [0],
        [0],
        color="#252525",
        linestyle="--",
        linewidth=1.6,
        label=(
            f"Churn geral | Overall churn: "
            f"{demographic_overall_churn_rate:.2f}%"
        )
    )
]

fig.legend(
    handles=demographic_legend,
    loc="lower center",
    bbox_to_anchor=(0.5, 0.065),
    ncol=3,
    frameon=False,
    fontsize=9,
    columnspacing=2
)

fig.text(
    0.5,
    0.03,
    (
        "Fonte | Source: IBM Telco Customer Churn "
        "• Microsoft Fabric • silver.customers"
    ),
    ha="center",
    fontsize=9,
    color=project_colors["neutral"]
)

plt.show()

plt.close(fig)

# ----------------------------------------------------------------------
# 13. Construir o gráfico de diferenças em pontos percentuais
# 13. Build the percentage-point difference chart
# ----------------------------------------------------------------------

ranking_plot = (
    demographic_difference_ranking
    .sort_values(
        "absolute_difference_pp",
        ascending=True
    )
    .copy()
)

ranking_labels = {

    "gender":
        "Masculino vs. feminino\nMale vs. female",

    "senior_citizen":
        "Idoso vs. não idoso\nSenior vs. non-senior",

    "partner":
        "Com vs. sem parceiro\nWith vs. without partner",

    "dependents":
        "Com vs. sem dependentes\nWith vs. without dependents"
}

ranking_plot["label"] = (
    ranking_plot["variable"]
    .map(ranking_labels)
)

ranking_colors = [
    project_colors["negative"]
    if value > 0
    else project_colors["secondary"]
    for value in ranking_plot["difference_pp"]
]

fig, ax = plt.subplots(
    figsize=(13, 7)
)

fig.patch.set_facecolor(
    project_colors["background"]
)

fig.subplots_adjust(
    left=0.25,
    right=0.95,
    top=0.77,
    bottom=0.25
)

fig.suptitle(
    "Diferenças nas taxas de churn | "
    "Churn Rate Differences",
    fontsize=16,
    fontweight="bold",
    color="#203040",
    y=0.95
)

fig.text(
    0.5,
    0.85,
    (
        "Categoria de comparação menos referência "
        "| Comparison category minus reference"
    ),
    ha="center",
    fontsize=10,
    color=project_colors["neutral"]
)

bars = ax.barh(
    ranking_plot["label"],
    ranking_plot["difference_pp"],
    color=ranking_colors,
    height=0.55
)

max_difference = float(
    ranking_plot["absolute_difference_pp"].max()
)

ranking_axis_limit = max(
    5,
    np.ceil(max_difference * 1.4)
)

ax.set_xlim(
    -ranking_axis_limit,
    ranking_axis_limit
)

ax.axvline(
    0,
    color="#252525",
    linewidth=1.3
)

for bar, row in zip(
    bars,
    ranking_plot.itertuples()
):

    value = row.difference_pp

    offset = ranking_axis_limit * 0.025

    ax.text(
        value + offset if value >= 0 else value - offset,
        bar.get_y() + bar.get_height() / 2,
        f"{value:+.2f} p.p.",
        va="center",
        ha="left" if value >= 0 else "right",
        fontsize=10,
        fontweight="bold",
        color="#203040"
    )

ax.set_xlabel(
    "Pontos percentuais | Percentage points",
    fontsize=10,
    labelpad=10
)

ax.set_ylabel("")

ax.tick_params(
    axis="both",
    labelsize=9
)

ax.grid(
    axis="x",
    linestyle="--",
    alpha=0.35
)

ax.grid(
    axis="y",
    visible=False
)

ax.set_axisbelow(True)

sns.despine(
    ax=ax,
    left=True,
    top=True,
    right=True
)

ranking_legend = [

    Patch(
        facecolor=project_colors["negative"],
        label="Diferença positiva | Positive difference"
    ),

    Patch(
        facecolor=project_colors["secondary"],
        label="Diferença negativa | Negative difference"
    )
]

fig.legend(
    handles=ranking_legend,
    loc="lower center",
    bbox_to_anchor=(0.5, 0.085),
    ncol=2,
    frameon=False,
    fontsize=9
)

fig.text(
    0.5,
    0.035,
    (
        "Fonte | Source: IBM Telco Customer Churn "
        "• Microsoft Fabric • silver.customers"
    ),
    ha="center",
    fontsize=9,
    color=project_colors["neutral"]
)

plt.show()

plt.close(fig)

demographic_charts_generated += 1

# ----------------------------------------------------------------------
# 14. Validar a conclusão da análise
# 14. Validate analysis completion
# ----------------------------------------------------------------------

if demographic_charts_generated != 5:

    raise RuntimeError(
        "Quantidade incorreta de gráficos / "
        "Incorrect number of charts"
    )

if not df_eda.equals(demographic_original_snapshot):

    raise RuntimeError(
        "DataFrame original alterado / "
        "Original DataFrame modified"
    )

demographic_analysis_completed = True

# ----------------------------------------------------------------------
# 15. Exibir o resumo final
# 15. Display final summary
# ----------------------------------------------------------------------

print("=" * 75)

print(
    "Perfil demográfico e churn / "
    "Demographic profile and churn"
)

print("=" * 75)

print(
    f"Clientes analisados / Analyzed customers: "
    f"{demographic_total_customers}"
)

print(
    f"Com cancelamento / Churned: "
    f"{demographic_total_churned}"
)

print(
    f"Sem cancelamento / Non-churned: "
    f"{demographic_total_retained}"
)

print(
    f"Churn geral / Overall churn: "
    f"{demographic_overall_churn_rate:.4f}%"
)

print(
    f"Variáveis analisadas / Analyzed variables: "
    f"{len(demographic_columns)}"
)

print(
    f"Segmentos analisados / Analyzed segments: "
    f"{len(demographic_churn_summary)}"
)

for column in demographic_columns:

    print("-" * 75)

    print(
        f"Variável / Variable: {column}"
    )

    segment_data = demographic_churn_summary[
        demographic_churn_summary["variable"]
        == column
    ]

    for _, row in segment_data.iterrows():

        print(
            f"  Categoria / Category: "
            f"{row['category']}"
        )

        print(
            f"    Clientes / Customers: "
            f"{int(row['customer_count'])}"
        )

        print(
            f"    Cancelamentos / Churned: "
            f"{int(row['churned_customers'])}"
        )

        print(
            f"    Churn: "
            f"{row['churn_rate_pct']:.4f}%"
        )

        print(
            f"    Retenção / Retention: "
            f"{row['retention_rate_pct']:.4f}%"
        )

        print(
            f"    Diferença geral / Overall gap: "
            f"{row['difference_overall_pp']:+.4f} p.p."
        )

        print(
            f"    Participação nos cancelamentos / "
            f"Churn contribution: "
            f"{row['churn_contribution_pct']:.4f}%"
        )

    comparison_row = demographic_churn_comparison[
        demographic_churn_comparison["variable"]
        == column
    ].iloc[0]

    print(
        f"  Referência / Reference: "
        f"{comparison_row['reference_category']}"
    )

    print(
        f"  Comparação / Comparison: "
        f"{comparison_row['comparison_category']}"
    )

    print(
        f"  Diferença / Difference: "
        f"{comparison_row['difference_pp']:+.4f} p.p."
    )

    print(
        f"  Razão de proporções / Proportion ratio: "
        f"{comparison_row['proportion_ratio']:.4f}"
    )

    print(
        f"  Diferença relativa / Relative difference: "
        f"{comparison_row['relative_difference_pct']:+.4f}%"
    )

print("=" * 75)

print(
    "Ranking das diferenças absolutas / "
    "Absolute difference ranking"
)

print("=" * 75)

for _, row in demographic_difference_ranking.iterrows():

    print(
        f"{int(row['rank'])}. "
        f"{row['variable']}: "
        f"{row['absolute_difference_pp']:.4f} p.p."
    )

print("-" * 75)

print(
    f"Gráficos gerados / Generated charts: "
    f"{demographic_charts_generated}"
)

print(
    f"Validações realizadas / Total validations: "
    f"{total_demographic_validations}"
)

print(
    f"Validações aprovadas / Passed validations: "
    f"{passed_demographic_validations}"
)

print(
    f"Validações reprovadas / Failed validations: "
    f"{len(failed_demographic_validations)}"
)

print(
    f"Regras reprovadas / Failed rules: "
    f"{failed_demographic_validations}"
)

print(
    f"DataFrame preservado / DataFrame preserved: "
    f"{df_eda.equals(demographic_original_snapshot)}"
)

print(
    f"Análise concluída / Analysis completed: "
    f"{demographic_analysis_completed}"
)

print("=" * 75)
print("Status: SUCCESS")
print("=" * 75)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ---
# 
# # PT-BR | Análise do perfil demográfico e sua associação com o churn
# 
# ## 1. Objetivo
# 
# Investigar as diferenças nas proporções de cancelamento entre segmentos demográficos, identificando características associadas ao comportamento de churn e estabelecendo hipóteses para análises posteriores.
# 
# Foram consideradas quatro variáveis demográficas.
# 
# - `gender`
# - `senior_citizen`
# - `partner`
# - `dependents`
# 
# A análise contemplou 7.043 clientes distintos provenientes da tabela `silver.customers`.
# 
# ## 2. Metodologia
# 
# Os clientes foram agrupados de acordo com as categorias de cada variável demográfica.
# 
# Para cada segmento, foram calculados os seguintes indicadores.
# 
# - Quantidade de clientes.
# - Participação na carteira.
# - Quantidade de cancelamentos.
# - Quantidade de clientes sem cancelamento.
# - Taxa de churn.
# - Taxa de retenção.
# - Participação no volume total de cancelamentos.
# - Diferença em relação à taxa geral de churn.
# - Diferença entre grupos em pontos percentuais.
# - Razão entre proporções observadas.
# - Diferença percentual relativa.
# 
# A taxa geral de churn de 26,5370% foi utilizada como referência para a comparação dos segmentos.
# 
# ### 2.1. Fórmulas utilizadas
# 
# **Taxa de churn do segmento**
# 
# `Clientes com cancelamento no segmento / Total de clientes do segmento × 100`
# 
# **Taxa de retenção**
# 
# `100 − Taxa de churn`
# 
# **Participação nos cancelamentos**
# 
# `Cancelamentos do segmento / Total de cancelamentos × 100`
# 
# **Diferença em pontos percentuais**
# 
# `Taxa do grupo de comparação − Taxa do grupo de referência`
# 
# **Razão entre proporções**
# 
# `Taxa do grupo de comparação / Taxa do grupo de referência`
# 
# **Diferença percentual relativa**
# 
# `(Razão entre proporções − 1) × 100`
# 
# ### 2.2. Grupos de referência
# 
# | Variável | Referência | Comparação |
# |---|---|---|
# | gender | Female | Male |
# | senior_citizen | 0 | 1 |
# | partner | No | Yes |
# | dependents | No | Yes |
# 
# Os grupos de referência foram definidos previamente para garantir consistência na direção das comparações.
# 
# ## 3. Resultados por segmento demográfico
# 
# | Variável | Categoria | Clientes | Cancelamentos | Churn | Retenção |
# |---|---|---:|---:|---:|---:|
# | gender | Female | 3.488 | 939 | 26,92% | 73,08% |
# | gender | Male | 3.555 | 930 | 26,16% | 73,84% |
# | senior_citizen | 0 | 5.901 | 1.393 | 23,61% | 76,39% |
# | senior_citizen | 1 | 1.142 | 476 | 41,68% | 58,32% |
# | partner | No | 3.641 | 1.200 | 32,96% | 67,04% |
# | partner | Yes | 3.402 | 669 | 19,66% | 80,34% |
# | dependents | No | 4.933 | 1.543 | 31,28% | 68,72% |
# | dependents | Yes | 2.110 | 326 | 15,45% | 84,55% |
# 
# ## 4. Comparação entre grupos
# 
# | Variável | Taxa de referência | Taxa comparada | Diferença (p.p.) | Razão | Diferença relativa |
# |---|---:|---:|---:|---:|---:|
# | gender | 26,9209% | 26,1603% | -0,7605 | 0,9717 | -2,8251% |
# | senior_citizen | 23,6062% | 41,6813% | +18,0751 | 1,7657 | +76,5694% |
# | partner | 32,9580% | 19,6649% | -13,2931 | 0,5967 | -40,3334% |
# | dependents | 31,2791% | 15,4502% | -15,8289 | 0,4939 | -50,6053% |
# 
# As diferenças foram calculadas utilizando os valores originais, antes do arredondamento para apresentação.
# 
# ## 5. Participação na carteira e nos cancelamentos
# 
# | Segmento | Participação na carteira | Participação nos cancelamentos |
# |---|---:|---:|
# | Feminino | 49,52% | 50,24% |
# | Masculino | 50,48% | 49,76% |
# | Não idosos | 83,79% | 74,53% |
# | Idosos | 16,21% | 25,47% |
# | Sem parceiro | 51,70% | 64,21% |
# | Com parceiro | 48,30% | 35,79% |
# | Sem dependentes | 70,04% | 82,56% |
# | Com dependentes | 29,96% | 17,44% |
# 
# Os percentuais devem ser interpretados separadamente para cada variável.
# 
# Um mesmo cliente pode pertencer simultaneamente a segmentos de diferentes variáveis demográficas.
# 
# ## 6. Interpretação das variáveis
# 
# ### 6.1. Gênero — Gender
# 
# As taxas de churn observadas foram de 26,92% para clientes do gênero feminino e 26,16% para clientes do gênero masculino.
# 
# A diferença absoluta entre os grupos foi de aproximadamente 0,76 ponto percentual.
# 
# Essa foi a menor diferença identificada entre as quatro características demográficas analisadas.
# 
# Os resultados indicam comportamento semelhante entre as categorias em termos de proporção observada de cancelamentos.
# 
# A intensidade da associação e sua significância estatística serão avaliadas posteriormente.
# 
# ### 6.2. Cliente idoso — Senior Citizen
# 
# Os clientes classificados como idosos apresentaram taxa de churn de 41,68%, enquanto os clientes não classificados como idosos apresentaram taxa de 23,61%.
# 
# A diferença foi de 18,08 pontos percentuais.
# 
# A razão entre as proporções observadas foi de 1,7657, correspondendo a uma proporção de cancelamento aproximadamente 76,57% superior entre os clientes idosos.
# 
# Esse segmento representa 16,21% da carteira e concentra 25,47% dos cancelamentos.
# 
# Entre as características demográficas analisadas, essa variável apresentou a maior diferença absoluta entre categorias.
# 
# Os resultados justificam a investigação de possíveis diferenças relacionadas aos seguintes fatores.
# 
# - Modalidade contratual.
# - Tempo de permanência.
# - Cobranças mensais.
# - Serviços contratados.
# - Disponibilidade de suporte técnico.
# - Acessibilidade dos canais de atendimento.
# 
# As informações disponíveis não permitem determinar os motivos individuais dos cancelamentos.
# 
# ### 6.3. Presença de parceiro — Partner
# 
# Clientes com parceiro apresentaram taxa de churn de 19,66%, enquanto clientes sem parceiro apresentaram taxa de 32,96%.
# 
# A diferença observada foi de -13,29 pontos percentuais.
# 
# A razão entre proporções foi de 0,5967, correspondendo a uma proporção de cancelamento aproximadamente 40,33% inferior entre clientes com parceiro.
# 
# Clientes sem parceiro representam 51,70% da carteira e concentram 64,21% dos cancelamentos.
# 
# A associação observada deverá ser investigada conjuntamente com outras características demográficas, comerciais e contratuais.
# 
# ### 6.4. Presença de dependentes — Dependents
# 
# Clientes com dependentes apresentaram taxa de churn de 15,45%, enquanto clientes sem dependentes apresentaram taxa de 31,28%.
# 
# A diferença observada foi de -15,83 pontos percentuais.
# 
# A razão entre proporções foi de 0,4939, correspondendo a uma proporção de cancelamento aproximadamente 50,61% inferior entre clientes com dependentes.
# 
# Clientes sem dependentes representam 70,04% da carteira e concentram 82,56% dos cancelamentos.
# 
# Entre os segmentos demográficos analisados, os clientes com dependentes apresentaram a menor taxa de churn observada e a maior taxa de retenção, equivalente a 84,55%.
# 
# ## 7. Ranking das diferenças observadas
# 
# | Posição | Variável | Diferença absoluta (p.p.) |
# |---|---|---:|
# | 1 | senior_citizen | 18,0751 |
# | 2 | dependents | 15,8289 |
# | 3 | partner | 13,2931 |
# | 4 | gender | 0,7605 |
# 
# O ranking foi construído considerando a magnitude absoluta das diferenças entre as taxas de churn das categorias de cada variável.
# 
# Esse indicador possui finalidade descritiva e exploratória.
# 
# A posição no ranking não determina importância preditiva, significância estatística ou relação causal.
# 
# ## 8. Implicações de negócio
# 
# ### 8.1. Investigação da experiência do cliente
# 
# Avaliar possíveis diferenças na experiência dos clientes considerando os serviços contratados, os canais de atendimento e as condições comerciais.
# 
# ### 8.2. Estratégias de retenção
# 
# Investigar os segmentos que apresentam simultaneamente elevada proporção de cancelamento e participação relevante no volume total de cancelamentos.
# 
# ### 8.3. Segmentação da carteira
# 
# Desenvolver análises combinando características demográficas com informações comportamentais e contratuais.
# 
# ### 8.4. Priorização financeira
# 
# Avaliar posteriormente o impacto financeiro dos cancelamentos considerando as cobranças mensais, o tamanho dos segmentos e os custos das possíveis ações de retenção.
# 
# As estratégias comerciais deverão priorizar necessidades identificadas e características dos serviços, evitando decisões discriminatórias baseadas exclusivamente em atributos demográficos.
# 
# ## 9. Hipóteses para análises multivariadas
# 
# As seguintes questões serão investigadas nas próximas etapas.
# 
# 1. A diferença de churn entre clientes idosos e não idosos permanece após considerar o tipo de contrato?
# 2. Existe associação entre a presença de parceiro e a presença de dependentes?
# 3. Clientes com dependentes apresentam maior tempo de permanência?
# 4. A composição dos serviços contratados varia entre os segmentos demográficos?
# 5. As diferenças observadas permanecem após considerar as cobranças mensais?
# 6. A contratação de suporte técnico está associada a diferenças nas taxas de churn entre grupos demográficos?
# 
# Essas hipóteses deverão ser avaliadas por meio de análises complementares.
# 
# ## 10. Implicações para a modelagem preditiva
# 
# As variáveis demográficas deverão ser avaliadas considerando sua contribuição preditiva, possíveis redundâncias e implicações relacionadas ao uso responsável dos dados.
# 
# As próximas etapas deverão contemplar:
# 
# - Testes de independência pelo método qui-quadrado.
# - Avaliação da intensidade de associação pelo V de Cramér.
# - Investigação de associações entre variáveis explicativas.
# - Avaliação de possíveis variáveis de confusão.
# - Comparação de modelos com e sem atributos demográficos.
# - Avaliação de desempenho entre diferentes grupos.
# - Monitoramento de possíveis vieses.
# - Avaliação da estabilidade dos resultados.
# 
# A seleção de atributos deverá considerar critérios estatísticos, preditivos, operacionais e éticos.
# 
# ## 11. Limitações metodológicas
# 
# A análise possui caráter observacional e exploratório.
# 
# As razões calculadas representam comparações entre proporções observadas na base disponível.
# 
# Essas medidas não estabelecem diretamente probabilidades futuras de cancelamento.
# 
# As diferenças identificadas podem ser influenciadas por características comerciais, contratuais e comportamentais ainda não consideradas simultaneamente.
# 
# Os resultados também não permitem estabelecer relações causais entre características demográficas e cancelamento.
# 
# Os testes de significância estatística e as medidas de tamanho de efeito serão realizados em etapas posteriores.
# 
# ## 12. Validação e reconciliação
# 
# | Indicador | Resultado |
# |---|---:|
# | Clientes analisados | 7.043 |
# | Clientes com cancelamento | 1.869 |
# | Clientes sem cancelamento | 5.174 |
# | Taxa geral de churn | 26,5370% |
# | Variáveis analisadas | 4 |
# | Segmentos analisados | 8 |
# | Comparações realizadas | 4 |
# | Gráficos gerados | 5 |
# | Validações realizadas | 24 |
# | Validações aprovadas | 24 |
# | Validações reprovadas | 0 |
# | DataFrame preservado | Sim |
# | Status | SUCCESS |
# 
# As quatro variáveis apresentaram reconciliação das quantidades de clientes, cancelamentos, retenções e taxas ponderadas de churn.
# 
# A taxa ponderada de cada variável reproduziu a taxa geral de churn da população analisada.
# 
# ## 13. Conclusão
# 
# A análise identificou diferenças descritivas nas proporções de cancelamento associadas à classificação de cliente idoso, à presença de dependentes e à presença de parceiro.
# 
# A variável gênero apresentou a menor diferença observada entre as categorias analisadas.
# 
# Os resultados estabelecem uma base para o aprofundamento das análises de serviços contratados, modalidades contratuais, faturamento e métodos de pagamento.
# 
# Todos os registros foram preservados para as próximas etapas.
# 
# ---
# 
# # EN | Demographic Profile and Its Association with Churn
# 
# ## 1. Objective
# 
# Investigate differences in churn proportions across demographic segments, identifying characteristics associated with customer churn and establishing hypotheses for subsequent analyses.
# 
# Four demographic variables were considered.
# 
# - `gender`
# - `senior_citizen`
# - `partner`
# - `dependents`
# 
# The analysis covered 7,043 distinct customers from the `silver.customers` table.
# 
# ## 2. Methodology
# 
# Customers were grouped according to the categories of each demographic variable.
# 
# The following metrics were calculated for each segment.
# 
# - Customer count.
# - Share of the customer base.
# - Churned customer count.
# - Non-churned customer count.
# - Churn rate.
# - Retention rate.
# - Share of total churned customers.
# - Difference from the overall churn rate.
# - Percentage-point difference between groups.
# - Observed proportion ratio.
# - Relative percentage difference.
# 
# The overall churn rate of 26.5370% was used as a benchmark for segment comparisons.
# 
# ### 2.1. Applied formulas
# 
# **Segment churn rate**
# 
# `Churned customers in the segment / Total customers in the segment × 100`
# 
# **Retention rate**
# 
# `100 − Churn rate`
# 
# **Share of churned customers**
# 
# `Segment churned customers / Total churned customers × 100`
# 
# **Percentage-point difference**
# 
# `Comparison group rate − Reference group rate`
# 
# **Proportion ratio**
# 
# `Comparison group rate / Reference group rate`
# 
# **Relative percentage difference**
# 
# `(Proportion ratio − 1) × 100`
# 
# ### 2.2. Reference groups
# 
# | Variable | Reference | Comparison |
# |---|---|---|
# | gender | Female | Male |
# | senior_citizen | 0 | 1 |
# | partner | No | Yes |
# | dependents | No | Yes |
# 
# Reference groups were defined in advance to ensure consistency in the direction of comparisons.
# 
# ## 3. Results by demographic segment
# 
# | Variable | Category | Customers | Churned | Churn rate | Retention rate |
# |---|---|---:|---:|---:|---:|
# | gender | Female | 3,488 | 939 | 26.92% | 73.08% |
# | gender | Male | 3,555 | 930 | 26.16% | 73.84% |
# | senior_citizen | 0 | 5,901 | 1,393 | 23.61% | 76.39% |
# | senior_citizen | 1 | 1,142 | 476 | 41.68% | 58.32% |
# | partner | No | 3,641 | 1,200 | 32.96% | 67.04% |
# | partner | Yes | 3,402 | 669 | 19.66% | 80.34% |
# | dependents | No | 4,933 | 1,543 | 31.28% | 68.72% |
# | dependents | Yes | 2,110 | 326 | 15.45% | 84.55% |
# 
# ## 4. Group comparisons
# 
# | Variable | Reference rate | Comparison rate | Difference (p.p.) | Ratio | Relative difference |
# |---|---:|---:|---:|---:|---:|
# | gender | 26.9209% | 26.1603% | -0.7605 | 0.9717 | -2.8251% |
# | senior_citizen | 23.6062% | 41.6813% | +18.0751 | 1.7657 | +76.5694% |
# | partner | 32.9580% | 19.6649% | -13.2931 | 0.5967 | -40.3334% |
# | dependents | 31.2791% | 15.4502% | -15.8289 | 0.4939 | -50.6053% |
# 
# Differences were calculated using the original values before rounding for presentation.
# 
# ## 5. Customer base and churn contribution
# 
# | Segment | Customer base share | Share of churned customers |
# |---|---:|---:|
# | Female | 49.52% | 50.24% |
# | Male | 50.48% | 49.76% |
# | Non-senior customers | 83.79% | 74.53% |
# | Senior customers | 16.21% | 25.47% |
# | Without partner | 51.70% | 64.21% |
# | With partner | 48.30% | 35.79% |
# | Without dependents | 70.04% | 82.56% |
# | With dependents | 29.96% | 17.44% |
# 
# Percentages should be interpreted separately for each variable.
# 
# An individual customer may simultaneously belong to segments from different demographic variables.
# 
# ## 6. Variable interpretation
# 
# ### 6.1. Gender
# 
# Observed churn rates were 26.92% for female customers and 26.16% for male customers.
# 
# The absolute difference between groups was approximately 0.76 percentage points.
# 
# This was the smallest difference identified among the four demographic characteristics analyzed.
# 
# The results indicate similar observed churn proportions across gender categories.
# 
# Association strength and statistical significance will be assessed subsequently.
# 
# ### 6.2. Senior Citizen
# 
# Senior customers exhibited a churn rate of 41.68%, compared with 23.61% among non-senior customers.
# 
# The observed difference was 18.08 percentage points.
# 
# The observed proportion ratio was 1.7657, corresponding to an approximately 76.57% higher churn proportion among senior customers.
# 
# This segment represents 16.21% of the customer base and accounts for 25.47% of all churned customers.
# 
# Among the demographic characteristics analyzed, this variable exhibited the largest absolute difference between categories.
# 
# These findings support further investigation into potential differences related to:
# 
# - Contract type.
# - Customer tenure.
# - Monthly charges.
# - Subscribed services.
# - Technical support availability.
# - Accessibility of customer service channels.
# 
# The available information does not establish individual reasons for cancellation.
# 
# ### 6.3. Partner
# 
# Customers with a partner exhibited a churn rate of 19.66%, compared with 32.96% among customers without a partner.
# 
# The observed difference was -13.29 percentage points.
# 
# The proportion ratio was 0.5967, corresponding to an approximately 40.33% lower churn proportion among customers with a partner.
# 
# Customers without a partner represent 51.70% of the customer base and account for 64.21% of all churned customers.
# 
# The observed association should be investigated jointly with other demographic, commercial and contractual characteristics.
# 
# ### 6.4. Dependents
# 
# Customers with dependents exhibited a churn rate of 15.45%, compared with 31.28% among customers without dependents.
# 
# The observed difference was -15.83 percentage points.
# 
# The proportion ratio was 0.4939, corresponding to an approximately 50.61% lower churn proportion among customers with dependents.
# 
# Customers without dependents represent 70.04% of the customer base and account for 82.56% of all churned customers.
# 
# Among the demographic segments analyzed, customers with dependents exhibited the lowest observed churn rate and the highest retention rate, reaching 84.55%.
# 
# ## 7. Ranking of observed differences
# 
# | Rank | Variable | Absolute difference (p.p.) |
# |---|---|---:|
# | 1 | senior_citizen | 18.0751 |
# | 2 | dependents | 15.8289 |
# | 3 | partner | 13.2931 |
# | 4 | gender | 0.7605 |
# 
# The ranking was constructed using the absolute magnitude of churn rate differences between categories within each variable.
# 
# This indicator serves descriptive and exploratory purposes.
# 
# Ranking position does not establish predictive importance, statistical significance or causality.
# 
# ## 8. Business implications
# 
# ### 8.1. Customer experience investigation
# 
# Assess potential differences in customer experience considering subscribed services, support channels and commercial conditions.
# 
# ### 8.2. Retention strategies
# 
# Investigate segments exhibiting both high churn proportions and substantial contributions to total cancellations.
# 
# ### 8.3. Customer segmentation
# 
# Develop analyses combining demographic characteristics with behavioral and contractual information.
# 
# ### 8.4. Financial prioritization
# 
# Subsequently assess the financial impact of cancellations considering monthly charges, segment sizes and potential retention intervention costs.
# 
# Commercial strategies should prioritize identified customer needs and service characteristics while avoiding discriminatory decisions based exclusively on demographic attributes.
# 
# ## 9. Hypotheses for multivariate analysis
# 
# The following questions will be investigated in subsequent stages.
# 
# 1. Does the churn difference between senior and non-senior customers persist after accounting for contract type?
# 2. Is having a partner associated with having dependents?
# 3. Do customers with dependents exhibit longer tenure?
# 4. Does service subscription composition vary across demographic segments?
# 5. Do the observed differences persist after accounting for monthly charges?
# 6. Is technical support subscription associated with different churn rates across demographic groups?
# 
# These hypotheses should be assessed through complementary analyses.
# 
# ## 10. Implications for predictive modeling
# 
# Demographic variables should be evaluated considering their predictive contribution, potential redundancy and responsible data usage.
# 
# Subsequent stages should address:
# 
# - Chi-square tests of independence.
# - Association strength assessment using Cramér's V.
# - Investigation of associations between explanatory variables.
# - Assessment of potential confounding variables.
# - Model comparison with and without demographic features.
# - Performance evaluation across groups.
# - Potential bias monitoring.
# - Assessment of result stability.
# 
# Feature selection should consider statistical, predictive, operational and ethical criteria.
# 
# ## 11. Methodological limitations
# 
# This analysis is observational and exploratory.
# 
# The calculated ratios represent comparisons between observed proportions in the available dataset.
# 
# These measures do not directly establish future cancellation probabilities.
# 
# The identified differences may be influenced by commercial, contractual and behavioral characteristics that have not yet been considered simultaneously.
# 
# The results do not establish causal relationships between demographic characteristics and churn.
# 
# Statistical significance tests and effect size measures will be conducted in subsequent stages.
# 
# ## 12. Validation and reconciliation
# 
# | Metric | Result |
# |---|---:|
# | Customers analyzed | 7,043 |
# | Churned customers | 1,869 |
# | Non-churned customers | 5,174 |
# | Overall churn rate | 26.5370% |
# | Analyzed variables | 4 |
# | Analyzed segments | 8 |
# | Group comparisons | 4 |
# | Generated charts | 5 |
# | Total validations | 24 |
# | Passed validations | 24 |
# | Failed validations | 0 |
# | DataFrame preserved | Yes |
# | Status | SUCCESS |
# 
# All four variables successfully reconciled customer counts, churned customers, retained customers and weighted churn rates.
# 
# The weighted churn rate for each variable reproduced the overall churn rate of the analyzed population.
# 
# ## 13. Conclusion
# 
# The analysis identified descriptive differences in churn proportions associated with senior citizen status, dependents and partner status.
# 
# Gender exhibited the smallest observed difference among the analyzed categories.
# 
# The results provide a foundation for further investigation into subscribed services, contract types, billing preferences and payment methods.
# 
# All records were retained for subsequent analytical stages.
# 
# ---


# CELL ********************

# ======================================================================
# 20. Análise bivariada dos serviços contratados por churn
# 20. Bivariate analysis of subscribed services by churn
# ======================================================================

# ----------------------------------------------------------------------
# 1. Validar os pré-requisitos
# 1. Validate prerequisites
# ----------------------------------------------------------------------

service_analysis_completed = False

required_objects = [
    "df_eda",
    "business_key",
    "target_column",
    "expected_rows",
    "project_colors",
    "decimal_places",
    "pd",
    "np",
    "plt",
    "sns"
]

missing_objects = [
    name for name in required_objects
    if name not in globals()
]

if missing_objects:
    raise RuntimeError(
        f"Objetos ausentes / Missing objects: {missing_objects}"
    )

if not globals().get("demographic_analysis_completed", False):
    raise RuntimeError(
        "Análise demográfica não concluída / "
        "Demographic analysis not completed"
    )

from matplotlib.patches import Patch
from matplotlib.lines import Line2D
from matplotlib.ticker import PercentFormatter

# ----------------------------------------------------------------------
# 2. Configurar os serviços analisados
# 2. Configure analyzed services
# ----------------------------------------------------------------------

service_columns = [
    "phone_service",
    "multiple_lines",
    "internet_service",
    "online_security",
    "online_backup",
    "device_protection",
    "tech_support",
    "streaming_tv",
    "streaming_movies"
]

internet_addon_columns = [
    "online_security",
    "online_backup",
    "device_protection",
    "tech_support",
    "streaming_tv",
    "streaming_movies"
]

service_config = {

    "phone_service": {
        "title": "Telefonia | Phone Service",
        "categories": ["No", "Yes"],
        "reference": "No",
        "comparison": "Yes",
        "population": "All customers"
    },

    "multiple_lines": {
        "title": "Múltiplas linhas | Multiple Lines",
        "categories": ["No", "Yes", "No phone service"],
        "reference": "No",
        "comparison": "Yes",
        "population": "Phone customers"
    },

    "internet_service": {
        "title": "Internet | Internet Service",
        "categories": ["DSL", "Fiber optic", "No"],
        "reference": "DSL",
        "comparison": "Fiber optic",
        "population": "Internet customers"
    },

    "online_security": {
        "title": "Segurança online | Online Security",
        "categories": ["No", "Yes", "No internet service"],
        "reference": "No",
        "comparison": "Yes",
        "population": "Internet customers"
    },

    "online_backup": {
        "title": "Backup online | Online Backup",
        "categories": ["No", "Yes", "No internet service"],
        "reference": "No",
        "comparison": "Yes",
        "population": "Internet customers"
    },

    "device_protection": {
        "title": "Proteção | Device Protection",
        "categories": ["No", "Yes", "No internet service"],
        "reference": "No",
        "comparison": "Yes",
        "population": "Internet customers"
    },

    "tech_support": {
        "title": "Suporte técnico | Tech Support",
        "categories": ["No", "Yes", "No internet service"],
        "reference": "No",
        "comparison": "Yes",
        "population": "Internet customers"
    },

    "streaming_tv": {
        "title": "Streaming de TV | Streaming TV",
        "categories": ["No", "Yes", "No internet service"],
        "reference": "No",
        "comparison": "Yes",
        "population": "Internet customers"
    },

    "streaming_movies": {
        "title": "Streaming de filmes | Streaming Movies",
        "categories": ["No", "Yes", "No internet service"],
        "reference": "No",
        "comparison": "Yes",
        "population": "Internet customers"
    }
}

service_panels = [

    {
        "title": (
            "Telefonia e internet | "
            "Phone and Internet Services"
        ),
        "columns": [
            "phone_service",
            "multiple_lines",
            "internet_service"
        ]
    },

    {
        "title": (
            "Segurança e proteção | "
            "Security and Protection"
        ),
        "columns": [
            "online_security",
            "online_backup",
            "device_protection"
        ]
    },

    {
        "title": (
            "Suporte técnico e streaming | "
            "Technical Support and Streaming"
        ),
        "columns": [
            "tech_support",
            "streaming_tv",
            "streaming_movies"
        ]
    }
]

# ----------------------------------------------------------------------
# 3. Preparar o DataFrame analítico
# 3. Prepare the analytical DataFrame
# ----------------------------------------------------------------------

service_original_snapshot = df_eda.copy(deep=True)

service_required_columns = (
    [business_key, target_column]
    + service_columns
)

service_missing_columns = [
    column
    for column in service_required_columns
    if column not in df_eda.columns
]

if service_missing_columns:

    raise ValueError(
        "Colunas ausentes / Missing columns: "
        f"{service_missing_columns}"
    )

df_services = df_eda[
    service_required_columns
].copy(deep=True)

if df_services.isna().any().any():

    raise ValueError(
        "Valores ausentes encontrados / Missing values found"
    )

if not df_services[target_column].isin(
    ["No", "Yes"]
).all():

    raise ValueError(
        "Valores de churn inválidos / Invalid churn values"
    )

for column in service_columns:

    df_services[column] = (
        df_services[column]
        .astype("string")
        .str.strip()
    )

    observed_categories = set(
        df_services[column].unique()
    )

    expected_categories = set(
        service_config[column]["categories"]
    )

    if observed_categories != expected_categories:

        raise ValueError(
            f"Categorias inesperadas / Unexpected categories: "
            f"{column} - {observed_categories}"
        )

# ----------------------------------------------------------------------
# 4. Criar o indicador de churn
# 4. Create the churn indicator
# ----------------------------------------------------------------------

df_services["churn_flag"] = (
    df_services[target_column]
    .eq("Yes")
    .astype("int8")
)

service_total_customers = len(df_services)

service_total_churned = int(
    df_services["churn_flag"].sum()
)

service_total_retained = (
    service_total_customers
    - service_total_churned
)

if (
    service_total_customers == 0
    or service_total_churned == 0
):

    raise ValueError(
        "População inválida / Invalid population"
    )

service_overall_churn_rate = float(
    df_services["churn_flag"].mean() * 100
)

# ----------------------------------------------------------------------
# 5. Identificar as populações elegíveis
# 5. Identify eligible populations
# ----------------------------------------------------------------------

phone_eligible_mask = (
    df_services["phone_service"] == "Yes"
)

internet_eligible_mask = (
    df_services["internet_service"]
    .isin(["DSL", "Fiber optic"])
)

phone_eligible_customers = int(
    phone_eligible_mask.sum()
)

internet_eligible_customers = int(
    internet_eligible_mask.sum()
)

customers_without_phone = int(
    (~phone_eligible_mask).sum()
)

customers_without_internet = int(
    (~internet_eligible_mask).sum()
)

# ----------------------------------------------------------------------
# 6. Validar as regras de elegibilidade
# 6. Validate eligibility rules
# ----------------------------------------------------------------------

service_eligibility_checks = {}

service_eligibility_checks["multiple_lines"] = bool(
    (
        df_services["multiple_lines"]
        .eq("No phone service")
        == (~phone_eligible_mask)
    ).all()
)

for column in internet_addon_columns:

    service_eligibility_checks[column] = bool(
        (
            df_services[column]
            .eq("No internet service")
            == (~internet_eligible_mask)
        ).all()
    )

failed_eligibility_checks = [
    column
    for column, passed in service_eligibility_checks.items()
    if not passed
]

if failed_eligibility_checks:

    raise ValueError(
        "Inconsistências de elegibilidade / "
        "Eligibility inconsistencies: "
        f"{failed_eligibility_checks}"
    )

# ----------------------------------------------------------------------
# 7. Calcular indicadores por categoria
# 7. Calculate category-level metrics
# ----------------------------------------------------------------------

service_segment_records = []

for column in service_columns:

    grouped_data = (
        df_services
        .groupby(
            column,
            observed=True,
            sort=False
        )
        .agg(
            customer_count=(business_key, "size"),
            churned_customers=("churn_flag", "sum"),
            churn_proportion=("churn_flag", "mean")
        )
        .reset_index()
    )

    for _, row in grouped_data.iterrows():

        category = str(row[column])

        customer_count = int(
            row["customer_count"]
        )

        churned_customers = int(
            row["churned_customers"]
        )

        retained_customers = (
            customer_count - churned_customers
        )

        churn_rate_pct = float(
            row["churn_proportion"] * 100
        )

        retention_rate_pct = (
            100 - churn_rate_pct
        )

        customer_share_pct = (
            customer_count
            / service_total_customers
            * 100
        )

        churn_contribution_pct = (
            churned_customers
            / service_total_churned
            * 100
        )

        overall_difference_pp = (
            churn_rate_pct
            - service_overall_churn_rate
        )

        included_in_comparison = category in [
            service_config[column]["reference"],
            service_config[column]["comparison"]
        ]

        service_segment_records.append({

            "variable": column,

            "category": category,

            "customer_count": customer_count,

            "retained_customers": retained_customers,

            "churned_customers": churned_customers,

            "customer_share_pct": customer_share_pct,

            "churn_rate_pct": churn_rate_pct,

            "retention_rate_pct": retention_rate_pct,

            "churn_contribution_pct":
                churn_contribution_pct,

            "difference_overall_pp":
                overall_difference_pp,

            "included_in_comparison":
                included_in_comparison
        })

service_churn_summary = pd.DataFrame(
    service_segment_records
)

# ----------------------------------------------------------------------
# 8. Comparar os serviços nas populações elegíveis
# 8. Compare services within eligible populations
# ----------------------------------------------------------------------

service_comparison_records = []

for column in service_columns:

    config = service_config[column]

    reference_category = config["reference"]

    comparison_category = config["comparison"]

    eligible_data = df_services.loc[
        df_services[column].isin(
            [reference_category, comparison_category]
        )
    ].copy()

    eligible_count = len(eligible_data)

    excluded_count = (
        service_total_customers - eligible_count
    )

    reference_data = eligible_data.loc[
        eligible_data[column] == reference_category
    ]

    comparison_data = eligible_data.loc[
        eligible_data[column] == comparison_category
    ]

    reference_count = len(reference_data)

    comparison_count = len(comparison_data)

    if reference_count == 0 or comparison_count == 0:

        raise ValueError(
            f"Grupo vazio / Empty group: {column}"
        )

    reference_churned = int(
        reference_data["churn_flag"].sum()
    )

    comparison_churned = int(
        comparison_data["churn_flag"].sum()
    )

    reference_rate = (
        reference_churned
        / reference_count
        * 100
    )

    comparison_rate = (
        comparison_churned
        / comparison_count
        * 100
    )

    eligible_churn_rate = float(
        eligible_data["churn_flag"].mean() * 100
    )

    comparison_share_pct = (
        comparison_count
        / eligible_count
        * 100
    )

    # Diferença em pontos percentuais
    # Percentage-point difference

    difference_pp = (
        comparison_rate - reference_rate
    )

    # Razão entre proporções
    # Observed proportion ratio

    proportion_ratio = (
        comparison_rate / reference_rate
        if reference_rate > 0
        else np.nan
    )

    # Diferença percentual relativa
    # Relative percentage difference

    relative_difference_pct = (
        (proportion_ratio - 1) * 100
        if np.isfinite(proportion_ratio)
        else np.nan
    )

    if np.isclose(
        difference_pp,
        0,
        atol=1e-10,
        rtol=0
    ):

        direction = "Equal"

    elif difference_pp > 0:

        direction = "Higher"

    else:

        direction = "Lower"

    service_comparison_records.append({

        "variable": column,

        "eligible_population": config["population"],

        "eligible_customers": eligible_count,

        "excluded_customers": excluded_count,

        "eligible_churn_pct": eligible_churn_rate,

        "reference_category": reference_category,

        "comparison_category": comparison_category,

        "reference_count": reference_count,

        "comparison_count": comparison_count,

        "reference_churned": reference_churned,

        "comparison_churned": comparison_churned,

        "reference_churn_pct": reference_rate,

        "comparison_churn_pct": comparison_rate,

        "comparison_share_pct": comparison_share_pct,

        "difference_pp": difference_pp,

        "absolute_difference_pp": abs(difference_pp),

        "proportion_ratio": proportion_ratio,

        "relative_difference_pct":
            relative_difference_pct,

        "direction": direction
    })

service_churn_comparison = pd.DataFrame(
    service_comparison_records
)

# ----------------------------------------------------------------------
# 9. Construir o ranking das diferenças
# 9. Build the difference ranking
# ----------------------------------------------------------------------

service_difference_ranking = (
    service_churn_comparison
    .sort_values(
        "absolute_difference_pp",
        ascending=False
    )
    .reset_index(drop=True)
)

service_difference_ranking.insert(
    0,
    "rank",
    range(1, len(service_difference_ranking) + 1)
)

# ----------------------------------------------------------------------
# 10. Reconciliar os indicadores
# 10. Reconcile metrics
# ----------------------------------------------------------------------

service_reconciliation_records = []

for column in service_columns:

    variable_data = service_churn_summary.loc[
        service_churn_summary["variable"] == column
    ]

    comparison_row = service_churn_comparison.loc[
        service_churn_comparison["variable"] == column
    ].iloc[0]

    weighted_churn_rate = float(
        np.average(
            variable_data["churn_rate_pct"],
            weights=variable_data["customer_count"]
        )
    )

    eligible_weighted_rate = float(
        np.average(
            [
                comparison_row["reference_churn_pct"],
                comparison_row["comparison_churn_pct"]
            ],
            weights=[
                comparison_row["reference_count"],
                comparison_row["comparison_count"]
            ]
        )
    )

    service_reconciliation_records.append({

        "variable": column,

        "customer_count": int(
            variable_data["customer_count"].sum()
        ),

        "churned_customers": int(
            variable_data["churned_customers"].sum()
        ),

        "retained_customers": int(
            variable_data["retained_customers"].sum()
        ),

        "weighted_churn_pct": weighted_churn_rate,

        "overall_churn_pct":
            service_overall_churn_rate,

        "customer_share_pct": float(
            variable_data["customer_share_pct"].sum()
        ),

        "churn_contribution_pct": float(
            variable_data["churn_contribution_pct"].sum()
        ),

        "overall_rate_matches": bool(
            np.isclose(
                weighted_churn_rate,
                service_overall_churn_rate,
                atol=1e-8,
                rtol=0
            )
        ),

        "eligible_rate_matches": bool(
            np.isclose(
                eligible_weighted_rate,
                comparison_row["eligible_churn_pct"],
                atol=1e-8,
                rtol=0
            )
        )
    })

service_reconciliation = pd.DataFrame(
    service_reconciliation_records
)

# ----------------------------------------------------------------------
# 11. Validar os resultados
# 11. Validate results
# ----------------------------------------------------------------------

service_validations = {

    "expected_customer_count": (
        service_total_customers == expected_rows
    ),

    "unique_customer_ids": (
        df_services[business_key].is_unique
    ),

    "no_missing_values": (
        not df_services.isna().any().any()
    ),

    "expected_churned_count": (
        service_total_churned == 1869
    ),

    "expected_retained_count": (
        service_total_retained == 5174
    ),

    "expected_service_count": (
        service_churn_summary["variable"].nunique() == 9
    ),

    "expected_segment_count": (
        len(service_churn_summary) == 26
    ),

    "expected_comparison_count": (
        len(service_churn_comparison) == 9
    ),

    "no_duplicate_segments": (
        not service_churn_summary.duplicated(
            subset=["variable", "category"]
        ).any()
    ),

    "valid_churn_rates": (
        service_churn_summary["churn_rate_pct"]
        .between(0, 100).all()
    ),

    "valid_retention_rates": (
        service_churn_summary["retention_rate_pct"]
        .between(0, 100).all()
    ),

    "complementary_rates": np.allclose(
        service_churn_summary["churn_rate_pct"]
        + service_churn_summary["retention_rate_pct"],
        100.0
    ),

    "segment_count_consistency": (
        (
            service_churn_summary["churned_customers"]
            + service_churn_summary["retained_customers"]
        )
        == service_churn_summary["customer_count"]
    ).all(),

    "phone_population_consistency": (
        phone_eligible_customers
        + customers_without_phone
        == expected_rows
    ),

    "internet_population_consistency": (
        internet_eligible_customers
        + customers_without_internet
        == expected_rows
    ),

    "eligibility_rules": (
        len(failed_eligibility_checks) == 0
    ),

    "eligible_population_consistency": (
        (
            service_churn_comparison["eligible_customers"]
            + service_churn_comparison["excluded_customers"]
        ).eq(expected_rows).all()
    ),

    "comparison_group_consistency": (
        (
            service_churn_comparison["reference_count"]
            + service_churn_comparison["comparison_count"]
        )
        == service_churn_comparison["eligible_customers"]
    ).all(),

    "customer_reconciliation": (
        service_reconciliation["customer_count"]
        .eq(expected_rows).all()
    ),

    "churn_reconciliation": (
        service_reconciliation["churned_customers"]
        .eq(service_total_churned).all()
    ),

    "retention_reconciliation": (
        service_reconciliation["retained_customers"]
        .eq(service_total_retained).all()
    ),

    "overall_weighted_rate": (
        service_reconciliation["overall_rate_matches"]
        .all()
    ),

    "eligible_weighted_rate": (
        service_reconciliation["eligible_rate_matches"]
        .all()
    ),

    "customer_share_reconciliation": np.allclose(
        service_reconciliation["customer_share_pct"],
        100.0
    ),

    "churn_contribution_reconciliation": np.allclose(
        service_reconciliation["churn_contribution_pct"],
        100.0
    ),

    "valid_proportion_ratios": (
        np.isfinite(
            service_churn_comparison["proportion_ratio"]
        ).all()
        and service_churn_comparison[
            "proportion_ratio"
        ].ge(0).all()
    ),

    "valid_comparison_share": (
        service_churn_comparison["comparison_share_pct"]
        .between(0, 100).all()
    ),

    "original_dataframe_preserved": (
        df_eda.equals(service_original_snapshot)
    )
}

failed_service_validations = [
    rule
    for rule, passed in service_validations.items()
    if not bool(passed)
]

total_service_validations = len(
    service_validations
)

passed_service_validations = (
    total_service_validations
    - len(failed_service_validations)
)

if failed_service_validations:

    raise ValueError(
        "Falha nas validações / Validation failure: "
        f"{failed_service_validations}"
    )

# ----------------------------------------------------------------------
# 12. Apresentar as tabelas analíticas
# 12. Display analytical tables
# ----------------------------------------------------------------------

print("=" * 75)

print(
    "Serviços contratados e churn / "
    "Subscribed services and churn"
)

print("=" * 75)

print("\n01. Indicadores por categoria / Category metrics")

service_segment_report = service_churn_summary[
    [
        "variable",
        "category",
        "customer_count",
        "churned_customers",
        "retained_customers",
        "churn_rate_pct",
        "retention_rate_pct",
        "difference_overall_pp"
    ]
].round(decimal_places)

display(service_segment_report)

print(
    "\n02. Populações elegíveis / Eligible populations"
)

display(
    service_churn_comparison[
        [
            "variable",
            "eligible_population",
            "eligible_customers",
            "excluded_customers",
            "eligible_churn_pct",
            "comparison_share_pct"
        ]
    ].round(decimal_places)
)

print(
    "\n03. Comparação entre grupos / Group comparison"
)

service_comparison_report = service_churn_comparison[
    [
        "variable",
        "reference_category",
        "comparison_category",
        "reference_churn_pct",
        "comparison_churn_pct",
        "difference_pp",
        "proportion_ratio",
        "relative_difference_pct"
    ]
].round(decimal_places)

display(service_comparison_report)

print(
    "\n04. Participação nos cancelamentos / "
    "Share of churned customers"
)

display(
    service_churn_summary[
        [
            "variable",
            "category",
            "customer_count",
            "customer_share_pct",
            "churned_customers",
            "churn_contribution_pct"
        ]
    ].round(decimal_places)
)

print(
    "\n05. Ranking das diferenças / Difference ranking"
)

display(
    service_difference_ranking[
        [
            "rank",
            "variable",
            "difference_pp",
            "absolute_difference_pp",
            "proportion_ratio"
        ]
    ].round(decimal_places)
)

print("\n06. Reconciliação / Reconciliation")

display(
    service_reconciliation.round(decimal_places)
)

# ----------------------------------------------------------------------
# 13. Configurar as visualizações
# 13. Configure visualizations
# ----------------------------------------------------------------------

service_category_labels = {
    "No": "No",
    "Yes": "Yes",
    "DSL": "DSL",
    "Fiber optic": "Fiber optic",
    "No internet service": "No internet service",
    "No phone service": "No phone service"
}

service_charts_generated = 0
service_panels_generated = 0

service_max_rate = float(
    service_churn_summary["churn_rate_pct"].max()
)

service_axis_limit = max(
    60,
    np.ceil((service_max_rate + 10) / 10) * 10
)

service_axis_limit = min(
    100,
    service_axis_limit
)

# ----------------------------------------------------------------------
# 14. Construir os painéis dos serviços
# 14. Build service panels
# ----------------------------------------------------------------------

for panel in service_panels:

    fig, axes = plt.subplots(
        3,
        1,
        figsize=(13, 11)
    )

    fig.patch.set_facecolor(
        project_colors["background"]
    )

    fig.subplots_adjust(
        left=0.21,
        right=0.94,
        top=0.86,
        bottom=0.14,
        hspace=0.75
    )

    fig.suptitle(
        panel["title"],
        fontsize=16,
        fontweight="bold",
        color="#203040",
        y=0.97
    )

    fig.text(
        0.5,
        0.92,
        (
            f"N = {service_total_customers:,}"
            f"     |     Churn geral / Overall churn = "
            f"{service_overall_churn_rate:.2f}%"
        ),
        ha="center",
        fontsize=11,
        color=project_colors["neutral"]
    )

    for ax, column in zip(
        axes,
        panel["columns"]
    ):

        config = service_config[column]

        plot_data = (
            service_churn_summary[
                service_churn_summary["variable"]
                == column
            ]
            .set_index("category")
            .loc[config["categories"]]
            .reset_index()
        )

        plot_data["label"] = (
            plot_data["category"]
            .map(service_category_labels)
        )

        if column == "internet_service":

            plot_data.loc[
                plot_data["category"] == "No",
                "label"
            ] = "No internet service"

        # Definir as cores
        # Define colors

        bar_colors = []

        for row in plot_data.itertuples():

            if not row.included_in_comparison:

                bar_colors.append(
                    project_colors["neutral"]
                )

            elif row.churn_rate_pct > service_overall_churn_rate:

                bar_colors.append(
                    project_colors["negative"]
                )

            else:

                bar_colors.append(
                    project_colors["primary"]
                )

        bars = ax.barh(
            plot_data["label"],
            plot_data["churn_rate_pct"],
            color=bar_colors,
            height=0.54
        )

        ax.invert_yaxis()

        # Inserir a taxa geral de referência
        # Add overall reference rate

        ax.axvline(
            service_overall_churn_rate,
            color="#252525",
            linestyle="--",
            linewidth=1.5,
            zorder=3
        )

        # Posicionar os rótulos
        # Position data labels

        for bar, row in zip(
            bars,
            plot_data.itertuples()
        ):

            rate = row.churn_rate_pct

            label_position = rate + 0.8

            if (
                rate < service_overall_churn_rate
                and service_overall_churn_rate - rate < 8
            ):

                label_position = (
                    service_overall_churn_rate + 1
                )

            ax.text(
                label_position,
                bar.get_y() + bar.get_height() / 2,
                f"{rate:.2f}%",
                ha="left",
                va="center",
                fontsize=10,
                fontweight="bold",
                color="#203040"
            )

        ax.set_title(
            config["title"],
            fontsize=12,
            fontweight="bold",
            color="#203040",
            pad=10
        )

        ax.set_xlim(
            0,
            service_axis_limit
        )

        ax.xaxis.set_major_formatter(
            PercentFormatter(
                xmax=100,
                decimals=0
            )
        )

        ax.set_xlabel(
            "Taxa de churn | Churn rate",
            fontsize=9
        )

        ax.set_ylabel("")

        ax.tick_params(
            axis="both",
            labelsize=9
        )

        ax.grid(
            axis="x",
            linestyle="--",
            linewidth=0.7,
            alpha=0.35
        )

        ax.grid(
            axis="y",
            visible=False
        )

        ax.set_axisbelow(True)

        sns.despine(
            ax=ax,
            top=True,
            right=True,
            left=True
        )

        service_charts_generated += 1

    service_legend = [

        Patch(
            facecolor=project_colors["primary"],
            label="Até a média geral | At or below overall"
        ),

        Patch(
            facecolor=project_colors["negative"],
            label="Acima da média geral | Above overall"
        ),

        Patch(
            facecolor=project_colors["neutral"],
            label="Fora da comparação | Outside comparison"
        ),

        Line2D(
            [0],
            [0],
            color="#252525",
            linestyle="--",
            linewidth=1.5,
            label=(
                f"Churn geral | Overall churn: "
                f"{service_overall_churn_rate:.2f}%"
            )
        )
    ]

    fig.legend(
        handles=service_legend,
        loc="lower center",
        bbox_to_anchor=(0.5, 0.045),
        ncol=2,
        frameon=False,
        fontsize=9,
        columnspacing=2.5
    )

    fig.text(
        0.5,
        0.018,
        (
            "Fonte | Source: IBM Telco Customer Churn "
            "• Microsoft Fabric • silver.customers"
        ),
        ha="center",
        fontsize=9,
        color=project_colors["neutral"]
    )

    plt.show()

    plt.close(fig)

    service_panels_generated += 1

# ----------------------------------------------------------------------
# 15. Construir o ranking gráfico das diferenças
# 15. Build the graphical difference ranking
# ----------------------------------------------------------------------

service_ranking_labels = {

    "phone_service": "Telefonia | Phone",

    "multiple_lines": "Múltiplas linhas | Multiple Lines",

    "internet_service": "Fibra vs. DSL | Fiber vs. DSL",

    "online_security": "Segurança online | Online Security",

    "online_backup": "Backup online | Online Backup",

    "device_protection": "Proteção | Device Protection",

    "tech_support": "Suporte técnico | Tech Support",

    "streaming_tv": "Streaming de TV | Streaming TV",

    "streaming_movies": "Filmes | Streaming Movies"
}

service_ranking_plot = (
    service_difference_ranking
    .sort_values(
        "absolute_difference_pp",
        ascending=True
    )
    .copy()
)

service_ranking_plot["label"] = (
    service_ranking_plot["variable"]
    .map(service_ranking_labels)
)

service_ranking_colors = [
    project_colors["negative"]
    if value > 0
    else project_colors["secondary"]
    for value in service_ranking_plot["difference_pp"]
]

fig, ax = plt.subplots(
    figsize=(14, 8)
)

fig.patch.set_facecolor(
    project_colors["background"]
)

fig.subplots_adjust(
    left=0.29,
    right=0.94,
    top=0.80,
    bottom=0.22
)

fig.suptitle(
    "Diferenças de churn por serviço | "
    "Churn Differences by Service",
    fontsize=16,
    fontweight="bold",
    color="#203040",
    y=0.96
)

fig.text(
    0.5,
    0.88,
    (
        "Sim menos Não, exceto fibra menos DSL "
        "| Yes minus No, except Fiber minus DSL"
    ),
    ha="center",
    fontsize=10,
    color=project_colors["neutral"]
)

bars = ax.barh(
    service_ranking_plot["label"],
    service_ranking_plot["difference_pp"],
    color=service_ranking_colors,
    height=0.58
)

ranking_max_difference = float(
    service_ranking_plot["absolute_difference_pp"].max()
)

service_ranking_axis_limit = max(
    5,
    np.ceil(ranking_max_difference * 1.4)
)

ax.set_xlim(
    -service_ranking_axis_limit,
    service_ranking_axis_limit
)

ax.axvline(
    0,
    color="#252525",
    linewidth=1.3
)

for bar, row in zip(
    bars,
    service_ranking_plot.itertuples()
):

    value = row.difference_pp

    offset = service_ranking_axis_limit * 0.025

    ax.text(
        value + offset if value >= 0 else value - offset,
        bar.get_y() + bar.get_height() / 2,
        f"{value:+.2f} p.p.",
        ha="left" if value >= 0 else "right",
        va="center",
        fontsize=10,
        fontweight="bold",
        color="#203040"
    )

ax.set_xlabel(
    "Pontos percentuais | Percentage points",
    fontsize=10,
    labelpad=12
)

ax.set_ylabel("")

ax.tick_params(
    axis="both",
    labelsize=9
)

ax.grid(
    axis="x",
    linestyle="--",
    alpha=0.35
)

ax.grid(
    axis="y",
    visible=False
)

ax.set_axisbelow(True)

sns.despine(
    ax=ax,
    left=True,
    top=True,
    right=True
)

service_ranking_legend = [

    Patch(
        facecolor=project_colors["negative"],
        label="Diferença positiva | Positive difference"
    ),

    Patch(
        facecolor=project_colors["secondary"],
        label="Diferença negativa | Negative difference"
    )
]

fig.legend(
    handles=service_ranking_legend,
    loc="lower center",
    bbox_to_anchor=(0.5, 0.075),
    ncol=2,
    frameon=False,
    fontsize=10
)

fig.text(
    0.5,
    0.03,
    (
        "Fonte | Source: IBM Telco Customer Churn "
        "• Microsoft Fabric • silver.customers"
    ),
    ha="center",
    fontsize=9,
    color=project_colors["neutral"]
)

plt.show()

plt.close(fig)

service_charts_generated += 1

service_panels_generated += 1

# ----------------------------------------------------------------------
# 16. Validar a conclusão da análise
# 16. Validate analysis completion
# ----------------------------------------------------------------------

if service_charts_generated != 10:

    raise RuntimeError(
        "Quantidade incorreta de gráficos / "
        "Incorrect number of charts"
    )

if service_panels_generated != 4:

    raise RuntimeError(
        "Quantidade incorreta de painéis / "
        "Incorrect number of panels"
    )

if not df_eda.equals(service_original_snapshot):

    raise RuntimeError(
        "DataFrame original alterado / "
        "Original DataFrame modified"
    )

service_analysis_completed = True

# ----------------------------------------------------------------------
# 17. Apresentar o resumo final
# 17. Display final summary
# ----------------------------------------------------------------------

print("=" * 75)

print(
    "Serviços contratados e churn / "
    "Subscribed services and churn"
)

print("=" * 75)

print(
    f"Clientes analisados / Analyzed customers: "
    f"{service_total_customers}"
)

print(
    f"Cancelamentos / Churned customers: "
    f"{service_total_churned}"
)

print(
    f"Churn geral / Overall churn: "
    f"{service_overall_churn_rate:.4f}%"
)

print(
    f"Clientes com telefonia / Phone customers: "
    f"{phone_eligible_customers}"
)

print(
    f"Clientes sem telefonia / Without phone: "
    f"{customers_without_phone}"
)

print(
    f"Clientes com internet / Internet customers: "
    f"{internet_eligible_customers}"
)

print(
    f"Clientes sem internet / Without internet: "
    f"{customers_without_internet}"
)

print(
    f"Regras de elegibilidade aprovadas / "
    f"Passed eligibility rules: "
    f"{sum(service_eligibility_checks.values())}"
)

print("=" * 75)
print("Resultados por serviço / Results by service")
print("=" * 75)

for column in service_columns:

    print("-" * 75)

    print(f"Variável / Variable: {column}")

    segment_data = service_churn_summary.loc[
        service_churn_summary["variable"] == column
    ]

    for _, row in segment_data.iterrows():

        print(
            f"  {row['category']} | "
            f"N={int(row['customer_count'])} | "
            f"Churned={int(row['churned_customers'])} | "
            f"Churn={row['churn_rate_pct']:.4f}% | "
            f"Share={row['churn_contribution_pct']:.4f}%"
        )

    comparison_row = service_churn_comparison.loc[
        service_churn_comparison["variable"] == column
    ].iloc[0]

    print(
        f"  Elegíveis / Eligible: "
        f"{int(comparison_row['eligible_customers'])}"
    )

    print(
        f"  Referência / Reference: "
        f"{comparison_row['reference_category']}"
    )

    print(
        f"  Comparação / Comparison: "
        f"{comparison_row['comparison_category']}"
    )

    print(
        f"  Participação no grupo elegível / "
        f"Eligible group share: "
        f"{comparison_row['comparison_share_pct']:.4f}%"
    )

    print(
        f"  Diferença / Difference: "
        f"{comparison_row['difference_pp']:+.4f} p.p."
    )

    print(
        f"  Razão de proporções / Proportion ratio: "
        f"{comparison_row['proportion_ratio']:.4f}"
    )

    print(
        f"  Diferença relativa / Relative difference: "
        f"{comparison_row['relative_difference_pct']:+.4f}%"
    )

print("=" * 75)

print(
    "Ranking das diferenças / Difference ranking"
)

print("=" * 75)

for _, row in service_difference_ranking.iterrows():

    print(
        f"{int(row['rank'])}. "
        f"{row['variable']}: "
        f"{row['difference_pp']:+.4f} p.p."
    )

print("=" * 75)

print(
    "Validação final / Final validation"
)

print("=" * 75)

print(
    f"Variáveis analisadas / Analyzed variables: "
    f"{len(service_columns)}"
)

print(
    f"Categorias analisadas / Analyzed categories: "
    f"{len(service_churn_summary)}"
)

print(
    f"Comparações / Comparisons: "
    f"{len(service_churn_comparison)}"
)

print(
    f"Painéis gerados / Generated panels: "
    f"{service_panels_generated}"
)

print(
    f"Gráficos gerados / Generated charts: "
    f"{service_charts_generated}"
)

print(
    f"Validações realizadas / Total validations: "
    f"{total_service_validations}"
)

print(
    f"Validações aprovadas / Passed validations: "
    f"{passed_service_validations}"
)

print(
    f"Validações reprovadas / Failed validations: "
    f"{len(failed_service_validations)}"
)

print(
    f"Regras reprovadas / Failed rules: "
    f"{failed_service_validations}"
)

print(
    f"DataFrame preservado / DataFrame preserved: "
    f"{df_eda.equals(service_original_snapshot)}"
)

print(
    f"Análise concluída / Analysis completed: "
    f"{service_analysis_completed}"
)

print("=" * 75)
print("Status: SUCCESS")
print("=" * 75)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ======================================================================
# 21. Interpretação dinâmica dos serviços contratados e churn
# 21. Dynamic interpretation of subscribed services and churn
# ======================================================================

# ----------------------------------------------------------------------
# 1. Validar os pré-requisitos
# 1. Validate prerequisites
# ----------------------------------------------------------------------

from IPython.display import Markdown
from IPython.display import display as display_markdown

service_interpretation_completed = False

required_objects = [
    "service_churn_summary",
    "service_churn_comparison",
    "service_difference_ranking",
    "service_reconciliation",
    "service_total_customers",
    "service_total_churned",
    "service_total_retained",
    "service_overall_churn_rate",
    "phone_eligible_customers",
    "internet_eligible_customers",
    "customers_without_phone",
    "customers_without_internet",
    "service_charts_generated",
    "service_panels_generated",
    "passed_service_validations",
    "total_service_validations",
    "failed_service_validations",
    "service_columns",
    "np"
]

missing_objects = [
    name for name in required_objects
    if name not in globals()
]

if missing_objects:

    raise RuntimeError(
        "Objetos ausentes / Missing objects: "
        f"{missing_objects}"
    )

if not globals().get("service_analysis_completed", False):

    raise RuntimeError(
        "Análise dos serviços não concluída / "
        "Service analysis not completed"
    )

# ----------------------------------------------------------------------
# 2. Validar os resultados da célula anterior
# 2. Validate previous cell results
# ----------------------------------------------------------------------

interpretation_validations = {

    "expected_variables": (
        len(service_churn_comparison) == 9
    ),

    "expected_categories": (
        len(service_churn_summary) == 26
    ),

    "expected_ranking": (
        len(service_difference_ranking) == 9
    ),

    "correct_population": (
        service_total_customers
        == service_total_churned + service_total_retained
    ),

    "no_failed_validations": (
        len(failed_service_validations) == 0
    ),

    "all_validations_passed": (
        passed_service_validations
        == total_service_validations
    ),

    "overall_reconciliation": (
        service_reconciliation[
            "overall_rate_matches"
        ].all()
    ),

    "eligible_reconciliation": (
        service_reconciliation[
            "eligible_rate_matches"
        ].all()
    ),

    "unique_service_comparisons": (
        service_churn_comparison["variable"].is_unique
    ),

    "finite_comparisons": (
        np.isfinite(
            service_churn_comparison[
                [
                    "reference_churn_pct",
                    "comparison_churn_pct",
                    "difference_pp",
                    "proportion_ratio",
                    "relative_difference_pct"
                ]
            ].to_numpy(dtype=float)
        ).all()
    )
}

failed_interpretation_validations = [
    rule
    for rule, passed in interpretation_validations.items()
    if not bool(passed)
]

if failed_interpretation_validations:

    raise ValueError(
        "Falha na validação da documentação / "
        "Documentation validation failure: "
        f"{failed_interpretation_validations}"
    )

# ----------------------------------------------------------------------
# 3. Definir os nomes bilíngues
# 3. Define bilingual names
# ----------------------------------------------------------------------

service_names_pt = {

    "phone_service": "Telefonia",

    "multiple_lines": "Múltiplas linhas",

    "internet_service": "Tecnologia de internet",

    "online_security": "Segurança online",

    "online_backup": "Backup online",

    "device_protection": "Proteção de dispositivos",

    "tech_support": "Suporte técnico",

    "streaming_tv": "Streaming de televisão",

    "streaming_movies": "Streaming de filmes"
}

service_names_en = {

    "phone_service": "Phone service",

    "multiple_lines": "Multiple lines",

    "internet_service": "Internet technology",

    "online_security": "Online security",

    "online_backup": "Online backup",

    "device_protection": "Device protection",

    "tech_support": "Technical support",

    "streaming_tv": "Streaming TV",

    "streaming_movies": "Streaming movies"
}

service_categories_pt = {

    "Yes": "Sim",

    "No": "Não",

    "DSL": "DSL",

    "Fiber optic": "Fibra óptica",

    "No internet service": "Sem internet",

    "No phone service": "Sem telefonia"
}

service_categories_en = {

    "Yes": "Yes",

    "No": "No",

    "DSL": "DSL",

    "Fiber optic": "Fiber optic",

    "No internet service": "No internet",

    "No phone service": "No phone"
}

# ----------------------------------------------------------------------
# 4. Criar funções de formatação
# 4. Create formatting functions
# ----------------------------------------------------------------------

def format_service_number(
    value,
    decimals=2,
    language="pt"
):

    formatted = f"{value:,.{decimals}f}"

    if language == "pt":

        formatted = (
            formatted
            .replace(",", "TEMP")
            .replace(".", ",")
            .replace("TEMP", ".")
        )

    return formatted


def format_service_percentage(
    value,
    language="pt"
):

    return (
        format_service_number(
            value,
            decimals=2,
            language=language
        )
        + "%"
    )


def format_service_signed(
    value,
    language="pt",
    suffix=""
):

    sign = "+" if value > 0 else ""

    return (
        sign
        + format_service_number(
            value,
            decimals=2,
            language=language
        )
        + suffix
    )


def format_service_integer(
    value,
    language="pt"
):

    return format_service_number(
        value,
        decimals=0,
        language=language
    )

# ----------------------------------------------------------------------
# 5. Preparar as referências estatísticas
# 5. Prepare statistical references
# ----------------------------------------------------------------------

service_reference_table = (
    service_churn_comparison
    .set_index("variable")
    .copy()
)

service_ranked_table = (
    service_difference_ranking
    .sort_values("rank")
    .copy()
)

service_highest_difference = (
    service_ranked_table.iloc[0]
)

service_lowest_difference = (
    service_ranked_table.iloc[-1]
)

# ----------------------------------------------------------------------
# 6. Construir a tabela de indicadores por categoria
# 6. Build the category metrics table
# ----------------------------------------------------------------------

def build_service_segment_table(language="pt"):

    names = (
        service_names_pt
        if language == "pt"
        else service_names_en
    )

    categories = (
        service_categories_pt
        if language == "pt"
        else service_categories_en
    )

    if language == "pt":

        table_lines = [
            "| Serviço | Categoria | Clientes | Cancelamentos | Churn | Retenção |",
            "|---|---|---:|---:|---:|---:|"
        ]

    else:

        table_lines = [
            "| Service | Category | Customers | Churned | Churn | Retention |",
            "|---|---|---:|---:|---:|---:|"
        ]

    for column in service_columns:

        variable_data = service_churn_summary.loc[
            service_churn_summary["variable"] == column
        ]

        for row in variable_data.itertuples(index=False):

            category_label = categories.get(
                row.category,
                row.category
            )

            if (
                column == "internet_service"
                and row.category == "No"
            ):

                category_label = (
                    "Sem internet"
                    if language == "pt"
                    else "No internet"
                )

            table_lines.append(
                f"| {names[column]} "
                f"| {category_label} "
                f"| {format_service_integer(row.customer_count, language)} "
                f"| {format_service_integer(row.churned_customers, language)} "
                f"| {format_service_percentage(row.churn_rate_pct, language)} "
                f"| {format_service_percentage(row.retention_rate_pct, language)} |"
            )

    return "\n".join(table_lines)

# ----------------------------------------------------------------------
# 7. Construir a tabela de comparações
# 7. Build the comparison table
# ----------------------------------------------------------------------

def build_service_comparison_table(language="pt"):

    names = (
        service_names_pt
        if language == "pt"
        else service_names_en
    )

    categories = (
        service_categories_pt
        if language == "pt"
        else service_categories_en
    )

    if language == "pt":

        table_lines = [
            "| Serviço | Referência | Comparação | Churn ref. | Churn comp. | Diferença (p.p.) | Razão |",
            "|---|---|---|---:|---:|---:|---:|"
        ]

    else:

        table_lines = [
            "| Service | Reference | Comparison | Ref. churn | Comp. churn | Difference (p.p.) | Ratio |",
            "|---|---|---|---:|---:|---:|---:|"
        ]

    for row in service_churn_comparison.itertuples(
        index=False
    ):

        table_lines.append(
            f"| {names[row.variable]} "
            f"| {categories[row.reference_category]} "
            f"| {categories[row.comparison_category]} "
            f"| {format_service_percentage(row.reference_churn_pct, language)} "
            f"| {format_service_percentage(row.comparison_churn_pct, language)} "
            f"| {format_service_signed(row.difference_pp, language)} "
            f"| {format_service_number(row.proportion_ratio, 4, language)} |"
        )

    return "\n".join(table_lines)

# ----------------------------------------------------------------------
# 8. Construir a tabela de elegibilidade
# 8. Build the eligibility table
# ----------------------------------------------------------------------

def build_service_eligibility_table(language="pt"):

    names = (
        service_names_pt
        if language == "pt"
        else service_names_en
    )

    if language == "pt":

        table_lines = [
            "| Serviço | Elegíveis | Fora da comparação | Participação da categoria comparada |",
            "|---|---:|---:|---:|"
        ]

    else:

        table_lines = [
            "| Service | Eligible customers | Outside comparison | Comparison category share |",
            "|---|---:|---:|---:|"
        ]

    for row in service_churn_comparison.itertuples(
        index=False
    ):

        table_lines.append(
            f"| {names[row.variable]} "
            f"| {format_service_integer(row.eligible_customers, language)} "
            f"| {format_service_integer(row.excluded_customers, language)} "
            f"| {format_service_percentage(row.comparison_share_pct, language)} |"
        )

    return "\n".join(table_lines)

# ----------------------------------------------------------------------
# 9. Construir o ranking das diferenças
# 9. Build the difference ranking
# ----------------------------------------------------------------------

def build_service_ranking_table(language="pt"):

    names = (
        service_names_pt
        if language == "pt"
        else service_names_en
    )

    if language == "pt":

        table_lines = [
            "| Posição | Serviço | Diferença (p.p.) | Diferença absoluta | Diferença relativa |",
            "|---:|---|---:|---:|---:|"
        ]

    else:

        table_lines = [
            "| Rank | Service | Difference (p.p.) | Absolute difference | Relative difference |",
            "|---:|---|---:|---:|---:|"
        ]

    for row in service_ranked_table.itertuples(
        index=False
    ):

        table_lines.append(
            f"| {int(row.rank)} "
            f"| {names[row.variable]} "
            f"| {format_service_signed(row.difference_pp, language)} "
            f"| {format_service_number(row.absolute_difference_pp, 2, language)} "
            f"| {format_service_signed(row.relative_difference_pct, language, '%')} |"
        )

    return "\n".join(table_lines)

# ----------------------------------------------------------------------
# 10. Gerar interpretações individuais
# 10. Generate individual interpretations
# ----------------------------------------------------------------------

def build_service_interpretations(language="pt"):

    names = (
        service_names_pt
        if language == "pt"
        else service_names_en
    )

    categories = (
        service_categories_pt
        if language == "pt"
        else service_categories_en
    )

    interpretation_sections = []

    for position, column in enumerate(
        service_columns,
        start=1
    ):

        row = service_reference_table.loc[column]

        reference = categories[
            row["reference_category"]
        ]

        comparison = categories[
            row["comparison_category"]
        ]

        reference_rate = format_service_percentage(
            row["reference_churn_pct"],
            language
        )

        comparison_rate = format_service_percentage(
            row["comparison_churn_pct"],
            language
        )

        difference = format_service_number(
            abs(row["difference_pp"]),
            2,
            language
        )

        relative_difference = format_service_percentage(
            abs(row["relative_difference_pct"]),
            language
        )

        proportion_ratio = format_service_number(
            row["proportion_ratio"],
            4,
            language
        )

        eligible_customers = format_service_integer(
            row["eligible_customers"],
            language
        )

        reference_customers = format_service_integer(
            row["reference_count"],
            language
        )

        comparison_customers = format_service_integer(
            row["comparison_count"],
            language
        )

        if np.isclose(
            row["difference_pp"],
            0,
            atol=1e-10,
            rtol=0
        ):

            direction_pt = "igual"

            direction_en = "equal"

        elif row["difference_pp"] > 0:

            direction_pt = "superior"

            direction_en = "higher"

        else:

            direction_pt = "inferior"

            direction_en = "lower"

        if language == "pt":

            section = f"""
### 6.{position}. {names[column]}

A comparação contemplou {eligible_customers} clientes elegíveis.

| Indicador | {reference} | {comparison} |
|---|---:|---:|
| Clientes | {reference_customers} | {comparison_customers} |
| Taxa de churn | {reference_rate} | {comparison_rate} |

A categoria **{comparison}** apresentou uma taxa de churn {direction_pt} à categoria **{reference}**.

A magnitude da diferença foi de **{difference} pontos percentuais**.

A razão entre as proporções observadas foi de {proportion_ratio}, com diferença relativa de {relative_difference} em magnitude.
"""

        else:

            section = f"""
### 6.{position}. {names[column]}

The comparison covered {eligible_customers} eligible customers.

| Metric | {reference} | {comparison} |
|---|---:|---:|
| Customers | {reference_customers} | {comparison_customers} |
| Churn rate | {reference_rate} | {comparison_rate} |

The **{comparison}** category showed a {direction_en} churn rate compared with the **{reference}** category.

The magnitude of the difference was **{difference} percentage points**.

The observed proportion ratio was {proportion_ratio}, with a relative difference of {relative_difference} in magnitude.
"""

        interpretation_sections.append(section)

    return "\n".join(interpretation_sections)

# ----------------------------------------------------------------------
# 11. Preparar os principais indicadores
# 11. Prepare key metrics
# ----------------------------------------------------------------------

highest_service_pt = service_names_pt[
    service_highest_difference["variable"]
]

highest_service_en = service_names_en[
    service_highest_difference["variable"]
]

lowest_service_pt = service_names_pt[
    service_lowest_difference["variable"]
]

lowest_service_en = service_names_en[
    service_lowest_difference["variable"]
]

highest_gap_pt = format_service_number(
    service_highest_difference["absolute_difference_pp"],
    2,
    "pt"
)

highest_gap_en = format_service_number(
    service_highest_difference["absolute_difference_pp"],
    2,
    "en"
)

lowest_gap_pt = format_service_number(
    service_lowest_difference["absolute_difference_pp"],
    2,
    "pt"
)

lowest_gap_en = format_service_number(
    service_lowest_difference["absolute_difference_pp"],
    2,
    "en"
)

# ----------------------------------------------------------------------
# 12. Gerar a documentação em português
# 12. Generate Portuguese documentation
# ----------------------------------------------------------------------

service_markdown_pt = f"""

---

# PT-BR | Serviços contratados e sua associação com o churn

## 1. Objetivo

Investigar a associação entre os serviços contratados pelos clientes e as proporções observadas de cancelamento.

A análise contemplou nove variáveis relacionadas aos serviços de telecomunicações, considerando a população disponível na tabela `silver.customers`.

## 2. População analisada

| Indicador | Resultado |
|---|---:|
| Clientes analisados | {format_service_integer(service_total_customers)} |
| Clientes com cancelamento | {format_service_integer(service_total_churned)} |
| Clientes sem cancelamento | {format_service_integer(service_total_retained)} |
| Churn geral | {format_service_percentage(service_overall_churn_rate)} |
| Clientes com telefonia | {format_service_integer(phone_eligible_customers)} |
| Clientes sem telefonia | {format_service_integer(customers_without_phone)} |
| Clientes com internet | {format_service_integer(internet_eligible_customers)} |
| Clientes sem internet | {format_service_integer(customers_without_internet)} |

## 3. Metodologia

Foram calculados indicadores de frequência, participação na carteira, cancelamento, retenção e contribuição para o volume total de cancelamentos.

As comparações entre categorias consideraram diferenças em pontos percentuais, razões entre proporções e diferenças percentuais relativas.

### 3.1. Regras de elegibilidade

A população utilizada em cada comparação foi definida conforme a disponibilidade do serviço correspondente.

- Telefonia — todos os clientes.
- Múltiplas linhas — clientes com serviço telefônico.
- Tecnologia de internet — clientes com DSL ou fibra óptica.
- Serviços adicionais — clientes com acesso à internet.

As categorias referentes à ausência de serviços foram preservadas na análise geral.

A exclusão dessas categorias ocorreu exclusivamente nas comparações específicas entre populações elegíveis.

### 3.2. Indicadores de elegibilidade

{build_service_eligibility_table("pt")}

A participação da categoria comparada representa a proporção de clientes da categoria Yes dentro da população elegível.

Para a tecnologia de internet, o indicador representa a participação da fibra óptica entre clientes com internet.

## 4. Indicadores por categoria

{build_service_segment_table("pt")}

## 5. Comparação entre grupos elegíveis

{build_service_comparison_table("pt")}

As diferenças foram calculadas utilizando os valores originais antes do arredondamento.

A razão entre proporções utiliza a categoria de referência como denominador.

## 6. Interpretação individual dos serviços

{build_service_interpretations("pt")}

## 7. Ranking das diferenças observadas

{build_service_ranking_table("pt")}

O ranking considera a magnitude absoluta das diferenças entre as taxas de churn.

A maior diferença observada ocorreu na variável **{highest_service_pt}**, com {highest_gap_pt} pontos percentuais.

A menor diferença observada ocorreu na variável **{lowest_service_pt}**, com {lowest_gap_pt} pontos percentuais.

As comparações possuem populações elegíveis específicas. Essa característica deverá ser considerada durante a interpretação do ranking.

## 8. Interpretação de negócio

### 8.1. Tecnologia de internet

As diferenças entre clientes de fibra óptica e DSL justificam a investigação conjunta das características técnicas, comerciais e contratuais.

Análises posteriores deverão considerar possíveis diferenças de cobrança mensal, tempo de permanência e composição dos pacotes.

### 8.2. Segurança e suporte técnico

As associações observadas entre a contratação de serviços adicionais e o churn justificam investigações sobre a composição dos produtos contratados.

Também deverá ser considerada a possibilidade de clientes com maior tempo de relacionamento apresentarem padrões diferentes de contratação.

### 8.3. Serviços de streaming

A análise dos serviços de streaming deverá ser aprofundada considerando sua contratação conjunta, os valores cobrados e as características dos contratos.

### 8.4. Telefonia

As diferenças relacionadas à telefonia e às múltiplas linhas deverão ser avaliadas considerando os demais serviços contratados pelos clientes.

## 9. Hipóteses para investigação

1. As diferenças entre fibra óptica e DSL permanecem após considerar as cobranças mensais?
2. A associação entre suporte técnico e churn permanece dentro da mesma modalidade contratual?
3. Existe associação entre segurança online e tempo de permanência?
4. A quantidade de serviços adicionais está associada à retenção?
5. Clientes com serviços de streaming apresentam diferentes padrões de cobrança?
6. A contratação de múltiplos serviços está associada a diferenças no comportamento de cancelamento?
7. Existem combinações de serviços associadas a maiores proporções de churn?

## 10. Implicações para a engenharia de atributos

Os resultados permitem avaliar posteriormente a criação de atributos derivados.

- Quantidade de serviços adicionais contratados.
- Indicador de contratação de serviços de segurança.
- Indicador de contratação de suporte técnico.
- Indicador de contratação conjunta de streaming.
- Quantidade de serviços digitais.
- Combinações entre tecnologia de internet e suporte técnico.
- Interações entre cobranças mensais e quantidade de serviços.
- Indicadores de elegibilidade para serviços adicionais.

Os atributos deverão ser avaliados quanto à redundância, disponibilidade temporal e contribuição preditiva.

## 11. Limitações metodológicas

As diferenças observadas possuem caráter descritivo e exploratório.

A contratação de determinado serviço pode estar associada a outras características dos clientes, incluindo tempo de permanência, modalidade contratual e cobrança mensal.

A análise não permite estabelecer relações causais ou estimar diretamente o efeito de uma intervenção comercial.

Os testes de significância estatística, as medidas de tamanho de efeito e as análises multivariadas serão realizados posteriormente.

## 12. Validação e reconciliação

| Indicador | Resultado |
|---|---:|
| Variáveis analisadas | {len(service_columns)} |
| Categorias analisadas | {len(service_churn_summary)} |
| Comparações realizadas | {len(service_churn_comparison)} |
| Painéis gerados | {service_panels_generated} |
| Gráficos gerados | {service_charts_generated} |
| Validações realizadas | {total_service_validations} |
| Validações aprovadas | {passed_service_validations} |
| Validações reprovadas | {len(failed_service_validations)} |
| Status | SUCCESS |

As contagens e taxas ponderadas foram reconciliadas para a população geral e para as respectivas populações elegíveis.

## 13. Conclusão

A análise permitiu identificar diferenças nas proporções de churn entre clientes com diferentes serviços contratados.

As maiores diferenças observadas deverão orientar investigações complementares sobre o relacionamento entre serviços, contratos, cobranças e retenção.

Todos os registros foram preservados para as próximas etapas da análise exploratória.

---
"""

# ----------------------------------------------------------------------
# 13. Gerar a documentação em inglês
# 13. Generate English documentation
# ----------------------------------------------------------------------

service_markdown_en = f"""

# EN | Subscribed Services and Their Association with Churn

## 1. Objective

Investigate the association between subscribed services and observed customer churn proportions.

The analysis covered nine telecommunications service variables using the customer population available in the `silver.customers` table.

## 2. Analyzed population

| Metric | Result |
|---|---:|
| Customers analyzed | {format_service_integer(service_total_customers, "en")} |
| Churned customers | {format_service_integer(service_total_churned, "en")} |
| Non-churned customers | {format_service_integer(service_total_retained, "en")} |
| Overall churn | {format_service_percentage(service_overall_churn_rate, "en")} |
| Customers with phone service | {format_service_integer(phone_eligible_customers, "en")} |
| Customers without phone service | {format_service_integer(customers_without_phone, "en")} |
| Customers with internet service | {format_service_integer(internet_eligible_customers, "en")} |
| Customers without internet service | {format_service_integer(customers_without_internet, "en")} |

## 3. Methodology

Frequency, customer base share, churn, retention and contribution to total cancellations were calculated.

Category comparisons included percentage-point differences, observed proportion ratios and relative percentage differences.

### 3.1. Eligibility rules

The population used in each comparison was defined according to service availability.

- Phone service — all customers.
- Multiple lines — customers with phone service.
- Internet technology — customers with DSL or fiber optic.
- Additional services — customers with internet access.

Categories representing service unavailability were retained in the overall analysis.

These categories were excluded exclusively from specific comparisons between eligible populations.

### 3.2. Eligibility metrics

{build_service_eligibility_table("en")}

The comparison category share represents the proportion of customers in the Yes category within each eligible population.

For internet technology, this metric represents the share of fiber optic customers among internet subscribers.

## 4. Category-level metrics

{build_service_segment_table("en")}

## 5. Eligible group comparisons

{build_service_comparison_table("en")}

Differences were calculated using original values before rounding.

The proportion ratio uses the reference category rate as its denominator.

## 6. Individual service interpretation

{build_service_interpretations("en")}

## 7. Ranking of observed differences

{build_service_ranking_table("en")}

The ranking considers the absolute magnitude of churn rate differences.

The largest observed difference occurred for **{highest_service_en}**, reaching {highest_gap_en} percentage points.

The smallest observed difference occurred for **{lowest_service_en}**, reaching {lowest_gap_en} percentage points.

Each comparison has a specific eligible population. This characteristic should be considered when interpreting the ranking.

## 8. Business interpretation

### 8.1. Internet technology

Differences between fiber optic and DSL customers support further investigation into technical, commercial and contractual characteristics.

Subsequent analyses should consider potential differences in monthly charges, customer tenure and service package composition.

### 8.2. Security and technical support

The observed associations between additional service subscriptions and churn support further investigation into subscribed product composition.

Customers with longer relationships may also exhibit different service subscription patterns.

### 8.3. Streaming services

Streaming services should be further investigated considering joint subscriptions, customer charges and contract characteristics.

### 8.4. Phone service

Differences associated with phone service and multiple lines should be assessed alongside other subscribed services.

## 9. Hypotheses for further investigation

1. Do differences between fiber optic and DSL persist after accounting for monthly charges?
2. Does the association between technical support and churn persist within the same contract type?
3. Is online security subscription associated with customer tenure?
4. Is the number of additional services associated with customer retention?
5. Do streaming subscribers exhibit different billing patterns?
6. Are multiple service subscriptions associated with differences in churn behavior?
7. Are specific service combinations associated with higher churn proportions?

## 10. Implications for feature engineering

The results support subsequent evaluation of derived features.

- Number of subscribed additional services.
- Security service subscription indicator.
- Technical support subscription indicator.
- Combined streaming subscription indicator.
- Number of digital services.
- Internet technology and technical support combinations.
- Interactions between monthly charges and service count.
- Additional service eligibility indicators.

Features should be assessed for redundancy, temporal availability and predictive contribution.

## 11. Methodological limitations

The observed differences are descriptive and exploratory.

Service subscriptions may be associated with other customer characteristics, including tenure, contract type and monthly charges.

This analysis does not establish causal relationships or directly estimate the effect of commercial interventions.

Statistical significance tests, effect size measures and multivariate analyses will be performed subsequently.

## 12. Validation and reconciliation

| Metric | Result |
|---|---:|
| Analyzed variables | {len(service_columns)} |
| Analyzed categories | {len(service_churn_summary)} |
| Group comparisons | {len(service_churn_comparison)} |
| Generated panels | {service_panels_generated} |
| Generated charts | {service_charts_generated} |
| Total validations | {total_service_validations} |
| Passed validations | {passed_service_validations} |
| Failed validations | {len(failed_service_validations)} |
| Status | SUCCESS |

Customer counts and weighted rates were reconciled for both the overall customer base and the respective eligible populations.

## 13. Conclusion

The analysis identified differences in churn proportions across customers with different service subscriptions.

The largest observed differences should guide further investigation into relationships between subscribed services, contracts, charges and customer retention.

All records were retained for subsequent exploratory data analysis.

---
"""

# ----------------------------------------------------------------------
# 14. Consolidar e renderizar a documentação
# 14. Consolidate and render documentation
# ----------------------------------------------------------------------

service_interpretation_markdown = (
    service_markdown_pt
    + "\n\n"
    + service_markdown_en
)

if not service_interpretation_markdown.strip():

    raise RuntimeError(
        "Documentação vazia / Empty documentation"
    )

display_markdown(
    Markdown(service_interpretation_markdown)
)

# ----------------------------------------------------------------------
# 15. Registrar conclusão e resumo compacto
# 15. Record completion and compact summary
# ----------------------------------------------------------------------

service_interpretation_completed = True

print("=" * 75)

print(
    "Documentação dos serviços / "
    "Service documentation"
)

print("=" * 75)

print(
    f"Idiomas / Languages: PT-BR, EN"
)

print(
    f"Serviços documentados / Documented services: "
    f"{len(service_churn_comparison)}"
)

print(
    f"Validações adicionais / Additional validations: "
    f"{len(interpretation_validations)}"
)

print(
    f"Validações reprovadas / Failed validations: "
    f"{len(failed_interpretation_validations)}"
)

print("-" * 75)

print(
    "Ranking resumido / Summary ranking"
)

print("-" * 75)

for row in service_ranked_table.itertuples(index=False):

    print(
        f"{int(row.rank)}. "
        f"{row.variable} | "
        f"Ref={row.reference_churn_pct:.2f}% | "
        f"Comp={row.comparison_churn_pct:.2f}% | "
        f"Delta={row.difference_pp:+.2f} p.p."
    )

print("-" * 75)

print(
    f"Documentação concluída / Documentation completed: "
    f"{service_interpretation_completed}"
)

print("=" * 75)
print("Status: SUCCESS")
print("=" * 75)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 22 | Contratos, faturamento e pagamento × churn
# 22 | Contracts, billing and payment methods by churn

import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
from matplotlib.ticker import PercentFormatter

commercial_analysis_completed = False


def analyze_commercial(data):

    # A primeira categoria é a referência
    # First category is the reference

    groups = {
        "contract": [
            "Month-to-month",
            "One year",
            "Two year"
        ],
        "paperless_billing": [
            "No",
            "Yes"
        ],
        "payment_method": [
            "Electronic check",
            "Mailed check",
            "Bank transfer (automatic)",
            "Credit card (automatic)"
        ]
    }

    titles = [
        "Contrato | Contract",
        "Fatura digital | Paperless billing",
        "Forma de pagamento | Payment method"
    ]

    labels = [
        [
            "Mensal | Month-to-month",
            "Um ano | One year",
            "Dois anos | Two year"
        ],
        [
            "Não | No",
            "Sim | Yes"
        ],
        [
            "Cheque eletrônico | Electronic check",
            "Cheque por correio | Mailed check",
            "Transferência automática | Bank transfer (automatic)",
            "Cartão de crédito automático | Credit card (automatic)"
        ]
    ]

    # Preservação dos dados / Data preservation

    before = data.copy(deep=True)

    df = data[
        ["customer_id", "churn", *groups]
    ].copy()

    df["cancelled"] = df["churn"].eq("Yes").astype(int)

    n = len(df)
    lost = int(df["cancelled"].sum())

    checks = []

    def check(ok, name):
        if not ok:
            raise ValueError(f"Falha / Failed — {name}")
        checks.append(name)

    # Conferência da base / Input checks

    check(
        not df.isna().any().any(),
        "nulls"
    )

    check(
        df.customer_id.is_unique,
        "customer_id"
    )

    check(
        set(df.churn) == {"Yes", "No"},
        "churn"
    )

    check(
        (n, lost, n - lost) == (7043, 1869, 5174),
        "baseline"
    )

    overall = 100 * lost / n

    tables = []

    # Indicadores por variável
    # Metrics by variable

    for var, levels in groups.items():

        check(
            set(df[var]) == set(levels),
            f"{var} categories"
        )

        t = (
            df.groupby(
                var,
                observed=True
            )["cancelled"]
            .agg(
                customers="size",
                churned="sum"
            )
            .reindex(levels)
            .rename_axis("category")
            .reset_index()
        )

        t.insert(0, "variable", var)

        # Clientes retidos / Retained customers

        t["retained"] = (
            t.customers - t.churned
        )

        # Taxa de churn / Churn rate

        t["churn_pct"] = (
            100 * t.churned / t.customers
        )

        # Taxa de retenção / Retention rate

        t["retention_pct"] = (
            100 * t.retained / t.customers
        )

        # Participação na base / Customer share

        t["base_share_pct"] = (
            100 * t.customers / n
        )

        # Participação nos cancelamentos
        # Share of churned customers

        t["churn_share_pct"] = (
            100 * t.churned / lost
        )

        # Diferença em relação ao churn geral
        # Difference from overall churn

        t["gap_overall_pp"] = (
            t.churn_pct - overall
        )

        # Categoria de referência
        # Reference category

        ref = t.loc[0, "churn_pct"]

        check(
            ref > 0,
            f"{var} reference"
        )

        t["reference"] = levels[0]

        # Diferença em pontos percentuais
        # Percentage point difference

        t["gap_ref_pp"] = (
            t.churn_pct - ref
        )

        # Razão de proporções / Rate ratio

        t["rate_ratio"] = (
            t.churn_pct / ref
        )

        # Reconciliação por variável
        # Reconcile each variable separately

        check(
            t.customers.sum() == n,
            f"{var} customers"
        )

        check(
            t.churned.sum() == lost,
            f"{var} churned"
        )

        check(
            t.retained.sum() == n - lost,
            f"{var} retained"
        )

        check(
            np.isclose(
                t.base_share_pct.sum(),
                100
            ),
            f"{var} base share"
        )

        check(
            np.isclose(
                t.churn_share_pct.sum(),
                100
            ),
            f"{var} churn share"
        )

        weighted = np.average(
            t.churn_pct,
            weights=t.customers
        )

        check(
            np.isclose(weighted, overall),
            f"{var} weighted churn"
        )

        tables.append(t)

    # Consolidação dos resultados
    # Results consolidation

    summary = pd.concat(
        tables,
        ignore_index=True
    )

    comparisons = summary.loc[
        summary.category != summary.reference,
        [
            "variable",
            "reference",
            "category",
            "churn_pct",
            "gap_ref_pp",
            "rate_ratio"
        ]
    ].reset_index(drop=True)

    check(
        len(summary) == 9,
        "9 categories"
    )

    check(
        len(comparisons) == 6,
        "6 comparisons"
    )

    # Apresentação das tabelas
    # Table presentation

    print("=" * 75)
    print("Contratos, faturamento e pagamento × Churn")
    print("Contracts, billing and payment methods by churn")
    print("=" * 75)

    print("\n01. Indicadores por categoria / Category metrics")

    display(
        summary.drop(
            columns=[
                "reference",
                "gap_ref_pp",
                "rate_ratio"
            ]
        ).round(4)
    )

    print(
        "\n02. Comparações com a referência "
        "/ Reference comparisons"
    )

    display(comparisons.round(4))

    # Visualização gráfica / Data visualization

    fig, axes = plt.subplots(
        3,
        1,
        figsize=(13, 9),
        gridspec_kw={
            "height_ratios": [3, 2, 4]
        }
    )

    fig.subplots_adjust(
        left=.38,
        right=.95,
        top=.90,
        bottom=.12,
        hspace=.75
    )

    fig.suptitle(
        "Taxa de churn por categoria | Churn rate by category",
        fontsize=16,
        weight="bold"
    )

    limit = min(
        110,
        max(
            50,
            10 * np.ceil(
                (summary.churn_pct.max() + 8) / 10
            )
        )
    )

    for ax, t, title, names in zip(
        axes,
        tables,
        titles,
        labels
    ):

        rates = t.churn_pct.to_numpy()

        colors = np.where(
            rates > overall,
            "#D1495B",
            "#1F4E79"
        )

        bars = ax.barh(
            names,
            rates,
            color=colors,
            height=.58
        )

        ax.invert_yaxis()

        ax.tick_params(
            axis="y",
            labelsize=10
        )

        ax.set_xlim(0, limit)

        ax.xaxis.set_major_formatter(
            PercentFormatter(
                100,
                decimals=0
            )
        )

        ax.set_title(
            title,
            weight="bold",
            fontsize=12
        )

        ax.grid(False, axis="y")
        ax.set_axisbelow(True)

        # Linha de referência do churn geral
        # Overall churn reference line

        ax.axvline(
            overall,
            color="#222222",
            linestyle="--",
            linewidth=1.4
        )

        # Rótulos percentuais / Percentage labels

        ax.bar_label(
            bars,
            labels=[
                f"{r:.2f}%" for r in rates
            ],
            padding=4,
            fontsize=10,
            bbox=dict(
                facecolor="white",
                edgecolor="none",
                pad=1
            )
        )

    fig.text(
        .5,
        .055,
        f"Linha tracejada | Dashed line — "
        f"Churn geral | Overall churn = {overall:.2f}%",
        ha="center",
        fontsize=10
    )

    fig.text(
        .5,
        .02,
        "Fonte | Source — IBM Telco Customer Churn "
        "• Microsoft Fabric • silver.customers",
        ha="center",
        color="#6C757D",
        fontsize=9
    )

    plt.show()
    plt.close(fig)

    # Validação da preservação do DataFrame
    # DataFrame preservation validation

    check(
        data.equals(before),
        "DataFrame preserved"
    )

    # Resumo para interpretação
    # Interpretation summary

    print("\n" + "=" * 75)

    print(
        f"Resumo / Summary | N={n} "
        f"| Churn={lost} ({overall:.2f}%)"
    )

    print("=" * 75)

    for t in tables:

        print(
            f"\n{t.variable.iloc[0]} "
            f"| Ref={t.reference.iloc[0]}"
        )

        for r in t.itertuples():

            print(
                f"{r.category} "
                f"| {r.churned}/{r.customers} "
                f"= {r.churn_pct:.2f}% "
                f"| Delta={r.gap_ref_pp:+.2f} p.p. "
                f"| Ratio={r.rate_ratio:.3f} "
                f"| % dos cancelamentos "
                f"/ Churn share={r.churn_share_pct:.2f}%"
            )

    print("\n" + "=" * 75)

    print(
        f"Variáveis analisadas / Analyzed variables: "
        f"{len(groups)}"
    )

    print(
        f"Categorias analisadas / Analyzed categories: "
        f"{len(summary)}"
    )

    print(
        f"Comparações / Comparisons: "
        f"{len(comparisons)}"
    )

    print(
        f"Gráficos gerados / Generated charts: "
        f"{len(axes)}"
    )

    print(
        f"Validações aprovadas / Passed checks: "
        f"{len(checks)}"
    )

    print(
        f"DataFrame preservado / DataFrame preserved: "
        f"{data.equals(before)}"
    )

    return summary, comparisons


# Execução da análise / Analysis execution

commercial_churn_summary, commercial_churn_comparison = (
    analyze_commercial(df_eda)
)

commercial_analysis_completed = True

print(
    f"Análise concluída / Analysis completed: "
    f"{commercial_analysis_completed}"
)

print("=" * 75)
print("Status: SUCCESS")
print("=" * 75)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 23. Interpretação das condições comerciais e churn
# 23. Commercial terms and churn interpretation
# ============================================================

from IPython.display import Markdown
from IPython.display import display as show_report

commercial_interpretation_completed = False


def commercial_report(summary):

    # Formatação percentual / Percentage formatting

    def pct(value):
        return f"{value:.2f}".replace(".", ",")

    # Variáveis comerciais / Commercial variables

    sections = {
        "contract": "Contrato | Contract",
        "paperless_billing": (
            "Fatura digital | Paperless billing"
        ),
        "payment_method": (
            "Pagamento | Payment method"
        )
    }

    lines = [
        "# Condições comerciais e churn "
        "| Commercial terms and churn"
    ]

    # Interpretação por variável
    # Interpretation by variable

    for variable, title in sections.items():

        group = summary.loc[
            summary["variable"] == variable
        ]

        # Maior taxa de churn / Highest churn rate

        high = group.loc[
            group.churn_pct.idxmax()
        ]

        # Menor taxa de churn / Lowest churn rate

        low = group.loc[
            group.churn_pct.idxmin()
        ]

        # Maior volume de cancelamentos
        # Highest cancellation volume

        volume = group.loc[
            group.churned.idxmax()
        ]

        # Diferença em pontos percentuais
        # Percentage point difference

        gap = high.churn_pct - low.churn_pct

        # Documentação em português
        # Portuguese documentation

        pt = (
            f"**PT-BR** · A maior taxa ocorreu em "
            f"**{high.category}** "
            f"({high.churned}/{high.customers} = "
            f"{pct(high.churn_pct)}%) "
            f"e a menor em **{low.category}** "
            f"({pct(low.churn_pct)}%). "
            f"A diferença foi de **{pct(gap)} p.p.** "
            f"Em volume, **{volume.category}** "
            f"concentrou {volume.churned} "
            f"cancelamentos "
            f"({pct(volume.churn_share_pct)}% do total) "
            f"e representou "
            f"{pct(volume.base_share_pct)}% da base."
        )

        # Documentação em inglês
        # English documentation

        en = (
            f"**EN** · **{high.category}** "
            f"had the highest churn rate "
            f"({high.churn_pct:.2f}%) "
            f"and **{low.category}** the lowest "
            f"({low.churn_pct:.2f}%), "
            f"a gap of **{gap:.2f} percentage points**. "
            f"**{volume.category}** recorded "
            f"the most cancellations "
            f"({volume.churned}), "
            f"accounting for "
            f"{volume.churn_share_pct:.2f}% "
            f"of all cancellations and "
            f"{volume.base_share_pct:.2f}% "
            f"of customers."
        )

        lines.extend([
            f"## {title}",
            pt,
            en
        ])

    # Considerações metodológicas
    # Methodological considerations

    lines.extend([
        "**PT-BR** · Os mesmos clientes aparecem nas "
        "três análises. Não some os cancelamentos entre "
        "variáveis. As diferenças são descritivas. "
        "Vale verificar se persistem entre clientes "
        "com tempo de permanência semelhante.",

        "**EN** · Each analysis covers the same "
        "customers. Do not add cancellations across "
        "variables. These gaps are descriptive. "
        "Check whether they persist among customers "
        "with similar tenure."
    ])

    return "\n\n".join(lines)


# Geração da documentação
# Documentation generation

commercial_markdown = commercial_report(
    commercial_churn_summary
)

# Apresentação da documentação
# Documentation display

show_report(
    Markdown(commercial_markdown)
)

commercial_interpretation_completed = True

print("=" * 75)

print(
    "Documentação comercial "
    "/ Commercial documentation"
)

print(
    "Idiomas / Languages: PT-BR, EN"
)

print(
    "Variáveis documentadas / Documented variables: 3"
)

print(
    f"Documentação concluída / Documentation completed: "
    f"{commercial_interpretation_completed}"
)

print("=" * 75)
print("Status: SUCCESS")
print("=" * 75)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 24. Análise de correlação entre variáveis numéricas
# 24. Correlation analysis between numerical variables
# ============================================================

from itertools import combinations

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns


correlation_analysis_completed = False


def analyze_correlations(data):

    # --------------------------------------------------------
    # 1. Seleção das variáveis numéricas
    # 1. Numerical variable selection
    # --------------------------------------------------------

    cols = [
        "tenure",
        "monthly_charges",
        "total_charges"
    ]

    x = data[cols].astype(float).copy()

    # --------------------------------------------------------
    # 2. Validação da qualidade dos dados
    # 2. Data quality validation
    # --------------------------------------------------------

    if len(x) != 7043 or not data["customer_id"].is_unique:
        raise ValueError(
            "Verifique a base / Check customer count and IDs"
        )

    if (
        not np.isfinite(x.to_numpy()).all()
        or (x.nunique() < 2).any()
    ):
        raise ValueError(
            "Dados inválidos ou constantes "
            "/ Invalid or constant values"
        )

    # --------------------------------------------------------
    # 3. Correlação de Pearson
    # 3. Pearson correlation
    # --------------------------------------------------------

    pearson = x.corr(
        method="pearson"
    )

    # --------------------------------------------------------
    # 4. Correlação de Spearman
    # 4. Spearman correlation
    # --------------------------------------------------------

    spearman = x.corr(
        method="spearman"
    )

    # --------------------------------------------------------
    # 5. Validações matemáticas
    # 5. Mathematical validations
    # --------------------------------------------------------

    for matrix in (pearson, spearman):

        m = matrix.to_numpy()

        if not (
            np.isfinite(m).all()
            and np.abs(m).max() <= 1 + 1e-10
            and np.allclose(m, m.T)
            and np.allclose(np.diag(m), 1)
        ):
            raise ValueError(
                "Matriz inválida / Invalid matrix"
            )

    # --------------------------------------------------------
    # 6. Comparação dos pares de variáveis
    # 6. Variable pair comparison
    # --------------------------------------------------------

    pairs = pd.DataFrame(
        [
            (
                a,
                b,
                pearson.loc[a, b],
                spearman.loc[a, b]
            )
            for a, b in combinations(cols, 2)
        ],
        columns=[
            "variable_1",
            "variable_2",
            "pearson_r",
            "spearman_rho"
        ]
    )

    # --------------------------------------------------------
    # 7. Apresentação das matrizes
    # 7. Correlation matrix presentation
    # --------------------------------------------------------

    print("=" * 75)
    print("Análise de correlação / Correlation analysis")
    print("=" * 75)

    print(
        "\n01. Matriz de Pearson "
        "/ Pearson correlation matrix"
    )

    display(
        pearson.round(4).reset_index()
    )

    print(
        "\n02. Matriz de Spearman "
        "/ Spearman correlation matrix"
    )

    display(
        spearman.round(4).reset_index()
    )

    print(
        "\n03. Comparação dos coeficientes "
        "/ Correlation comparison"
    )

    display(pairs.round(4))

    # --------------------------------------------------------
    # 8. Mapas de calor
    # 8. Correlation heatmaps
    # --------------------------------------------------------

    labels = [
        "Permanência\nTenure",
        "Mensalidade\nMonthly charges",
        "Total acumulado\nTotal charges"
    ]

    fig, axes = plt.subplots(
        1,
        2,
        figsize=(13, 5.5)
    )

    fig.subplots_adjust(
        left=.13,
        right=.98,
        bottom=.25,
        top=.82,
        wspace=.55
    )

    fig.suptitle(
        "Correlações | Correlations   •   N = 7,043",
        weight="bold",
        fontsize=16
    )

    for ax, matrix, name in zip(
        axes,
        [pearson, spearman],
        ["Pearson", "Spearman"]
    ):

        sns.heatmap(
            matrix,
            ax=ax,
            annot=True,
            fmt=".3f",
            square=True,
            cmap="RdBu",
            center=0,
            vmin=-1,
            vmax=1,
            cbar=False,
            xticklabels=labels,
            yticklabels=labels,
            linewidths=1
        )

        ax.set_title(
            name,
            weight="bold"
        )

        ax.tick_params(
            axis="both",
            labelrotation=0,
            labelsize=9
        )

    # Legenda / Legend

    fig.text(
        .5,
        .085,
        "Vermelho | Red (−1)     •     "
        "Branco | White (0)     •     "
        "Azul | Blue (+1)",
        ha="center",
        fontsize=10
    )

    # Fonte / Source

    fig.text(
        .5,
        .025,
        "Fonte | Source — IBM Telco Customer Churn "
        "• Microsoft Fabric • silver.customers",
        ha="center",
        fontsize=9,
        color="#6C757D"
    )

    plt.show()
    plt.close(fig)

    return pearson, spearman, pairs


# ============================================================
# 9. Execução da análise
# 9. Analysis execution
# ============================================================

(
    pearson_matrix,
    spearman_matrix,
    correlation_summary
) = analyze_correlations(df_eda)


# ============================================================
# 10. Resumo dos resultados
# 10. Results summary
# ============================================================

print("\n" + "=" * 75)

print(
    "Resumo das correlações "
    "/ Correlation summary"
)

print("=" * 75)

print(
    correlation_summary.to_string(
        index=False,
        float_format="{:+.4f}".format
    )
)

print("-" * 75)

print(
    f"Clientes analisados / Analyzed customers: "
    f"{len(df_eda)}"
)

print(
    f"Variáveis analisadas / Analyzed variables: "
    f"{len(pearson_matrix)}"
)

print(
    f"Pares analisados / Analyzed pairs: "
    f"{len(correlation_summary)}"
)

print(
    "Métodos utilizados / Methods: Pearson, Spearman"
)

print(
    "Mapas de calor / Heatmaps: 2"
)

correlation_analysis_completed = True

print(
    f"Análise concluída / Analysis completed: "
    f"{correlation_analysis_completed}"
)

print("=" * 75)
print("Status: SUCCESS")
print("=" * 75)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # PT-BR | Interpretação das correlações
# 
# A análise incluiu 7.043 clientes de `silver.customers`. Pearson mede a associação linear entre os valores. Spearman mede a associação entre as posições dos clientes ao ordenar cada variável.
# 
# ## 1. Resultados da célula 24
# 
# | Par de variáveis | Pearson (r) | Spearman (ρ) |
# |---|---:|---:|
# | Permanência × Total acumulado | 0,826 | 0,890 |
# | Mensalidade × Total acumulado | 0,651 | 0,638 |
# | Permanência × Mensalidade | 0,248 | 0,276 |
# 
# Os coeficientes foram arredondados para três casas decimais.
# 
# ## 2. Interpretação de negócio
# 
# - **Permanência e total acumulado.** Foi a associação mais forte pelos dois métodos. Clientes com mais tempo de relacionamento tendem a acumular cobranças maiores, pois tiveram mais meses de faturamento.
# 
# - **Mensalidade e total acumulado.** Clientes com mensalidades maiores também tendem a acumular valores maiores. Um cliente recente com plano caro, porém, pode ter acumulado menos que um cliente antigo com plano econômico.
# 
# - **Permanência e mensalidade.** A associação foi fraca. Saber há quanto tempo o cliente está na operadora dá pouca informação sobre o valor da mensalidade atual.
# 
# ## 3. Implicações para a modelagem
# 
# A variável `churn` ficou fora das matrizes. Os coeficientes descrevem relações entre as três variáveis numéricas e não medem a capacidade de prever cancelamentos.
# 
# Manteremos as três variáveis nesta etapa. Para avaliar se `total_charges` acrescenta informação além de `tenure` e `monthly_charges`, compararemos o desempenho do mesmo modelo com e sem essa variável, usando as mesmas partições de validação cruzada nos dados de treino.
# 
# ---
# 
# # EN | Interpreting the correlations
# 
# The analysis covered 7,043 customers from `silver.customers`. Pearson measures linear association between values. Spearman measures association between customer ranks for each variable.
# 
# ## 1. Results from cell 24
# 
# | Variable pair | Pearson (r) | Spearman (ρ) |
# |---|---:|---:|
# | Tenure × Total charges | 0.826 | 0.890 |
# | Monthly charges × Total charges | 0.651 | 0.638 |
# | Tenure × Monthly charges | 0.248 | 0.276 |
# 
# Coefficients are rounded to three decimal places.
# 
# ## 2. Business interpretation
# 
# - **Tenure and total charges.** This pair showed the strongest association under both methods. Longer-standing customers tend to accumulate higher charges because they have had more billing cycles.
# 
# - **Monthly charges and total charges.** Customers with higher monthly charges also tend to accumulate higher totals. However, a new customer on an expensive plan may have accumulated less than a long-standing customer on a cheaper plan.
# 
# - **Tenure and monthly charges.** The association was weak. Tenure alone tells us little about a customer's current monthly bill.
# 
# ## 3. Modeling implications
# 
# The matrices exclude `churn`. The coefficients describe relationships among the three numerical variables and do not measure their ability to predict cancellations.
# 
# We will retain all three variables at this stage. To assess whether `total_charges` adds information beyond `tenure` and `monthly_charges`, we will compare the same model with and without this variable using identical cross-validation folds on the training data.


# CELL ********************

# ============================================================
# 26. Teste qui-quadrado de independência e V de Cramér
# 26. Chi-square test of independence and Cramér's V
# ============================================================

import numpy as np
import pandas as pd

from scipy.stats import chi2_contingency


categorical_tests_completed = False


def test_churn_associations(df):

    # --------------------------------------------------------
    # 1. Variáveis categóricas
    # 1. Categorical variables
    # --------------------------------------------------------

    variables = [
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

    # Nível de significância / Significance level

    alpha = 0.05

    n = len(df)

    # --------------------------------------------------------
    # 2. Validação dos dados
    # 2. Data validation
    # --------------------------------------------------------

    if n != 7043 or not df["customer_id"].is_unique:

        raise ValueError(
            "Confira os clientes "
            "/ Check customer IDs and count"
        )

    if df[
        ["customer_id", "churn"] + variables
    ].isna().any().any():

        raise ValueError(
            "Valores ausentes / Missing values"
        )

    if (
        df.churn.eq("No").sum(),
        df.churn.eq("Yes").sum()
    ) != (5174, 1869):

        raise ValueError(
            "Confira o churn / Check churn totals"
        )

    results = []

    examples = []

    # --------------------------------------------------------
    # 3. Tabelas de contingência
    # 3. Contingency tables
    # --------------------------------------------------------

    for var in variables:

        obs = pd.crosstab(
            df[var],
            df["churn"]
        )[["No", "Yes"]]

        k = len(obs)

        if k < 2 or obs.to_numpy().sum() != n:

            raise ValueError(
                f"Tabela inválida / Invalid table — {var}"
            )

        # ----------------------------------------------------
        # 4. Teste qui-quadrado de Pearson
        # 4. Pearson's chi-square test
        # ----------------------------------------------------

        chi2, p, dof, expected = chi2_contingency(
            obs,
            correction=False
        )

        # Verificação das frequências esperadas
        # Expected frequency validation

        if expected.min() < 5:

            raise ValueError(
                f"Revisar contagens esperadas "
                f"/ Check expected counts — {var}"
            )

        # ----------------------------------------------------
        # 5. V de Cramér
        # 5. Cramér's V
        # ----------------------------------------------------

        # Fórmula simplificada para churn binário
        # Simplified formula for binary churn

        v = np.sqrt(chi2 / n)

        results.append([
            var,
            k,
            chi2,
            dof,
            expected.min(),
            p,
            v
        ])

        # ----------------------------------------------------
        # 6. Exemplos educacionais
        # 6. Educational examples
        # ----------------------------------------------------

        if var in ["gender", "contract"]:

            examples.append(
                pd.DataFrame({
                    "variable": var,
                    "category": obs.index,
                    "customers": (
                        obs.sum(axis=1).to_numpy()
                    ),
                    "observed_yes": (
                        obs["Yes"].to_numpy()
                    ),
                    "expected_yes": expected[:, 1]
                })
            )

    # --------------------------------------------------------
    # 7. Consolidação dos testes
    # 7. Test consolidation
    # --------------------------------------------------------

    out = pd.DataFrame(
        results,
        columns=[
            "variable",
            "categories",
            "chi2",
            "dof",
            "min_expected",
            "p_raw",
            "cramers_v"
        ]
    ).sort_values("p_raw")

    # --------------------------------------------------------
    # 8. Correção de Holm
    # 8. Holm adjustment
    # --------------------------------------------------------

    factors = np.arange(
        len(out),
        0,
        -1
    )

    out["p_holm"] = np.minimum(
        1,
        np.maximum.accumulate(
            out.p_raw.to_numpy() * factors
        )
    )

    # --------------------------------------------------------
    # 9. Decisão estatística
    # 9. Statistical decision
    # --------------------------------------------------------

    out["reject_h0"] = (
        out.p_holm <= alpha
    )

    # --------------------------------------------------------
    # 10. Ranking de associação
    # 10. Association ranking
    # --------------------------------------------------------

    out = out.sort_values(
        "cramers_v",
        ascending=False
    ).reset_index(drop=True)

    return (
        out,
        pd.concat(
            examples,
            ignore_index=True
        )
    )


# ============================================================
# 11. Execução dos testes
# 11. Test execution
# ============================================================

categorical_tests, churn_examples = (
    test_churn_associations(df_eda)
)


# ============================================================
# 12. Frequências observadas e esperadas
# 12. Observed and expected frequencies
# ============================================================

print("=" * 80)

print(
    "Testes de hipóteses "
    "/ Hypothesis testing"
)

print("=" * 80)

print(
    "\n01. Cancelamentos observados e esperados "
    "/ Observed and expected churn counts"
)

print(
    churn_examples.round(2).to_string(
        index=False
    )
)


# ============================================================
# 13. Resultados estatísticos
# 13. Statistical results
# ============================================================

print(
    "\n02. Associação com churn "
    "/ Association with churn"
)

print(
    "Nível de significância "
    "/ Significance level: 0.05"
)

print(
    "Correção / Adjustment: Holm"
)

print("-" * 80)

print(
    categorical_tests[
        [
            "variable",
            "cramers_v",
            "p_raw",
            "p_holm",
            "reject_h0"
        ]
    ].to_string(
        index=False,
        formatters={
            "cramers_v": "{:.4f}".format,
            "p_raw": "{:.3g}".format,
            "p_holm": "{:.3g}".format
        }
    )
)


# ============================================================
# 14. Resumo final
# 14. Final summary
# ============================================================

categorical_tests_completed = True

print("\n" + "=" * 80)

print(
    f"Clientes analisados / Analyzed customers: "
    f"{len(df_eda)}"
)

print(
    f"Testes realizados / Tests performed: "
    f"{len(categorical_tests)}"
)

print(
    f"Hipóteses nulas rejeitadas / Rejected H0: "
    f"{categorical_tests['reject_h0'].sum()}"
)

print(
    f"Hipóteses nulas não rejeitadas "
    f"/ Non-rejected H0: "
    f"{(~categorical_tests['reject_h0']).sum()}"
)

print(
    f"Menor frequência esperada "
    f"/ Minimum expected frequency: "
    f"{categorical_tests['min_expected'].min():.4f}"
)

print(
    f"Análise concluída / Analysis completed: "
    f"{categorical_tests_completed}"
)

print("=" * 80)
print("Status: SUCCESS")
print("=" * 80)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 27. Mann-Whitney U e Delta de Cliff
# 27. Mann-Whitney U and Cliff's Delta
# ============================================================

import numpy as np
import pandas as pd

from scipy.stats import mannwhitneyu


numeric_tests_completed = False


# ============================================================
# 1. Função para cálculo do Delta de Cliff
# 1. Cliff's Delta calculation function
# ============================================================

def cliff_delta(yes, no):

    # Ordenação dos valores / Value sorting

    ordered = np.sort(no)

    # Comparações maiores / Greater comparisons

    wins = np.searchsorted(
        ordered,
        yes,
        side="left"
    ).sum()

    # Comparações menores / Lower comparisons

    losses = (
        len(no)
        - np.searchsorted(
            ordered,
            yes,
            side="right"
        )
    ).sum()

    # Empates contribuem com zero
    # Ties contribute zero

    return (
        (wins - losses)
        / (len(yes) * len(no))
    )


# ============================================================
# 2. Função principal de análise estatística
# 2. Main statistical analysis function
# ============================================================

def test_numeric_churn(df):

    # --------------------------------------------------------
    # 2.1. Variáveis numéricas
    # 2.1. Numerical variables
    # --------------------------------------------------------

    cols = [
        "tenure",
        "monthly_charges",
        "total_charges"
    ]

    # Reprodutibilidade / Reproducibility

    rng = np.random.default_rng(42)

    rows = []

    # --------------------------------------------------------
    # 2.2. Validação da base
    # 2.2. Dataset validation
    # --------------------------------------------------------

    if (
        len(df) != 7043
        or df["customer_id"].nunique() != 7043
    ):

        raise ValueError(
            "Verifique os clientes "
            "/ Check customer IDs"
        )

    # --------------------------------------------------------
    # 2.3. Separação dos grupos
    # 2.3. Group separation
    # --------------------------------------------------------

    yes = df.loc[
        df["churn"] == "Yes",
        cols
    ].astype(float)

    no = df.loc[
        df["churn"] == "No",
        cols
    ].astype(float)

    if (len(yes), len(no)) != (1869, 5174):

        raise ValueError(
            "Verifique os grupos "
            "/ Check churn groups"
        )

    # --------------------------------------------------------
    # 2.4. Análise de cada variável
    # 2.4. Individual variable analysis
    # --------------------------------------------------------

    for col in cols:

        x = yes[col].to_numpy()

        y = no[col].to_numpy()

        pooled = np.concatenate([x, y])

        # Validação numérica / Numerical validation

        if (
            not np.isfinite(pooled).all()
            or np.ptp(pooled) == 0
        ):

            raise ValueError(
                f"Verifique os valores "
                f"/ Check values — {col}"
            )

        # ----------------------------------------------------
        # 2.5. Teste bilateral de Mann-Whitney
        # 2.5. Two-sided Mann-Whitney test
        # ----------------------------------------------------

        u, p = mannwhitneyu(
            x,
            y,
            alternative="two-sided",
            method="asymptotic"
        )

        # ----------------------------------------------------
        # 2.6. Delta de Cliff
        # 2.6. Cliff's Delta
        # ----------------------------------------------------

        delta = (
            2 * u / (len(x) * len(y))
            - 1
        )

        # Reconciliação com cálculo independente
        # Reconciliation with independent calculation

        if (
            not np.isclose(
                delta,
                cliff_delta(x, y)
            )
            or not 0 <= p <= 1
        ):

            raise ValueError(
                f"Falha de validação "
                f"/ Validation failed — {col}"
            )

        # ----------------------------------------------------
        # 2.7. Bootstrap
        # 2.7. Bootstrap resampling
        # ----------------------------------------------------

        boot = [
            cliff_delta(
                rng.choice(x, len(x)),
                rng.choice(y, len(y))
            )
            for _ in range(2000)
        ]

        # ----------------------------------------------------
        # 2.8. Intervalo de confiança individual de 95%
        # 2.8. Individual 95% confidence interval
        # ----------------------------------------------------

        low, high = np.percentile(
            boot,
            [2.5, 97.5]
        )

        # Consolidação dos resultados
        # Results consolidation

        rows.append([
            col,
            np.median(x),
            np.median(y),
            u,
            p,
            delta,
            low,
            high
        ])

    # --------------------------------------------------------
    # 2.9. Construção do DataFrame de resultados
    # 2.9. Results DataFrame creation
    # --------------------------------------------------------

    out = pd.DataFrame(
        rows,
        columns=[
            "variable",
            "median_yes",
            "median_no",
            "u_yes",
            "p_raw",
            "delta",
            "ci_low",
            "ci_high"
        ]
    )

    # --------------------------------------------------------
    # 2.10. Correção de Holm para os três testes
    # 2.10. Holm adjustment for the three tests
    # --------------------------------------------------------

    ordered = out["p_raw"].sort_values()

    factors = np.arange(
        len(out),
        0,
        -1
    )

    out["p_holm"] = (
        (ordered * factors)
        .cummax()
        .clip(upper=1)
    )

    # --------------------------------------------------------
    # 2.11. Decisão estatística
    # 2.11. Statistical decision
    # --------------------------------------------------------

    out["reject_h0"] = (
        out["p_holm"] <= 0.05
    )

    return out


# ============================================================
# 3. Execução dos testes estatísticos
# 3. Statistical test execution
# ============================================================

numeric_original_snapshot = df_eda.copy(deep=True)

numeric_tests = test_numeric_churn(df_eda)


# ============================================================
# 4. Apresentação dos resultados
# 4. Results presentation
# ============================================================

print("=" * 85)

print(
    "Teste de Mann-Whitney U "
    "/ Mann-Whitney U test"
)

print("=" * 85)

print(
    "Com cancelamento / Churned: 1869"
)

print(
    "Sem cancelamento / Non-churned: 5174"
)

print(
    "Nível de significância "
    "/ Significance level: 0.05"
)

print(
    "Correção / Adjustment: Holm"
)

print(
    "Reamostragens / Bootstrap samples: 2000"
)

print("-" * 85)

print(
    "\n01. Resultados estatísticos "
    "/ Statistical results\n"
)

print(
    numeric_tests.to_string(
        index=False,
        formatters={
            "p_raw": "{:.3g}".format,
            "p_holm": "{:.3g}".format,
            "delta": "{:+.4f}".format,
            "ci_low": "{:+.4f}".format,
            "ci_high": "{:+.4f}".format,
            "u_yes": "{:.1f}".format,
            "median_yes": "{:.3f}".format,
            "median_no": "{:.3f}".format
        }
    )
)


# ============================================================
# 5. Validação da preservação dos dados
# 5. Data preservation validation
# ============================================================

if not df_eda.equals(numeric_original_snapshot):

    raise ValueError(
        "DataFrame alterado / DataFrame modified"
    )


# ============================================================
# 6. Resumo final
# 6. Final summary
# ============================================================

numeric_tests_completed = True

print("\n" + "=" * 85)

print(
    f"Clientes analisados / Analyzed customers: "
    f"{len(df_eda)}"
)

print(
    f"Variáveis analisadas / Analyzed variables: "
    f"{len(numeric_tests)}"
)

print(
    f"Testes realizados / Tests performed: "
    f"{len(numeric_tests)}"
)

print(
    f"Hipóteses nulas rejeitadas / Rejected H0: "
    f"{numeric_tests['reject_h0'].sum()}"
)

print(
    f"Hipóteses nulas não rejeitadas "
    f"/ Non-rejected H0: "
    f"{(~numeric_tests['reject_h0']).sum()}"
)

print(
    f"DataFrame preservado / DataFrame preserved: "
    f"{df_eda.equals(numeric_original_snapshot)}"
)

print(
    f"Análise concluída / Analysis completed: "
    f"{numeric_tests_completed}"
)

print("=" * 85)
print("Status: SUCCESS")
print("=" * 85)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # PT-BR | Conclusões da análise exploratória
# 
# Dos 7.043 clientes da tabela `silver.customers`, 1.869 cancelaram o serviço (26,54%). Os contratos mensais representavam 55,02% da carteira e concentraram **88,55% dos cancelamentos**.
# 
# ## Churn por tipo de contrato
# 
# | Contrato | Clientes | Cancelamentos | Taxa de churn |
# |---|---:|---:|---:|
# | Mensal | 3.875 | 1.655 | 42,71% |
# | Um ano | 1.473 | 166 | 11,27% |
# | Dois anos | 1.695 | 48 | 2,83% |
# | **Total** | **7.043** | **1.869** | **26,54%** |
# 
# ## O que merece investigação?
# 
# - A mediana de permanência foi de 10 meses entre os clientes que cancelaram e de 38 meses entre os que permaneceram.
# 
# - A mensalidade média foi maior entre os clientes que cancelaram (74,44) do que entre os que permaneceram (61,27).
# 
# - O churn foi de 41,89% entre clientes de fibra óptica e de 18,96% entre clientes de DSL.
# 
# Essas diferenças ajudam a definir prioridades de investigação. Os dados, por si só, não revelam o motivo dos cancelamentos.
# 
# Na camada Gold, vamos agrupar os indicadores por tipo de contrato e faixa de permanência.
# 
# Entre clientes com tempo de permanência semelhante, o churn ainda é maior nos contratos mensais?
# 
# ---
# 
# # EN | Exploratory analysis findings
# 
# Of the 7,043 customers in `silver.customers`, 1,869 canceled their service (26.54%). Month-to-month contracts represented 55.02% of customers and accounted for **88.55% of cancellations**.
# 
# ## Churn by contract type
# 
# | Contract | Customers | Cancellations | Churn rate |
# |---|---:|---:|---:|
# | Month-to-month | 3,875 | 1,655 | 42.71% |
# | One year | 1,473 | 166 | 11.27% |
# | Two years | 1,695 | 48 | 2.83% |
# | **Total** | **7,043** | **1,869** | **26.54%** |
# 
# ## What warrants further investigation?
# 
# - Median tenure was 10 months for customers who canceled and 38 months for those who stayed.
# 
# - Average monthly charges were higher for customers who canceled (74.44) than for those who stayed (61.27).
# 
# - Churn was 41.89% among fiber optic customers and 18.96% among DSL customers.
# 
# These differences help prioritize further investigation. The data alone cannot establish why customers canceled.
# 
# In the Gold layer, we will group the metrics by contract type and tenure range.
# 
# Among customers with similar tenure, is churn still higher for month-to-month contracts?


# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
