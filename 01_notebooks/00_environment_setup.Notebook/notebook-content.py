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

# # 00 — Environment Setup | Configuração do Ambiente
# 
# ## Customer Analytics & Churn Prediction
# 
# **Platform / Plataforma:** Microsoft Fabric  
# **Lakehouse:** lh_customer_churn  
# **Language / Linguagem:** PySpark (Python)  
# **Author / Autor:** André Lutes Galvão  
# 
# ---
# 
# ## PT-BR | Objetivo
# 
# Validar o ambiente de execução do Microsoft Fabric antes do início do processamento dos dados, garantindo que os recursos necessários estejam disponíveis e contribuindo para a reprodutibilidade do projeto.
# 
# ### Escopo
# 
# - Verificar as versões do Python e Apache Spark.
# - Identificar as versões das bibliotecas utilizadas.
# - Validar a conexão com o Lakehouse.
# - Verificar os esquemas da arquitetura Medallion.
# - Validar a disponibilidade do arquivo CSV de origem.
# 
# ---
# 
# ## EN | Objective
# 
# Validate the Microsoft Fabric execution environment before data processing begins, ensuring that the required resources are available and supporting project reproducibility.
# 
# ### Scope
# 
# - Check Python and Apache Spark versions.
# - Identify the versions of the required libraries.
# - Validate the Lakehouse connection.
# - Verify the Medallion architecture schemas.
# - Validate source CSV file availability.


# CELL ********************

# ============================================================
# 01 — Validação do ambiente de execução
# 01 — Runtime environment validation
# ============================================================

# Importar biblioteca padrão do Python
# Import Python standard library
import platform

# Verificar as versões do Python e Apache Spark
# Check Python and Apache Spark versions
print(f"Python Version: {platform.python_version()}")
print(f"Apache Spark Version: {spark.version}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 02 — Verificação das bibliotecas instaladas
# 02 — Installed library version check
# ============================================================

# Importar recursos para consultar versões dos pacotes
# Import utilities to retrieve package versions
from importlib.metadata import version, PackageNotFoundError

# Definir bibliotecas do projeto
# Define project libraries
libraries = [
    "numpy",
    "pandas",
    "pyspark",
    "matplotlib",
    "seaborn",
    "scikit-learn",
    "scipy",
    "mlflow",
    "shap",
    "xgboost",
    "lightgbm"
]

# Verificar disponibilidade e versões
# Check availability and versions
for library in libraries:
    try:
        print(f"{library:<20} {version(library)}")
    except PackageNotFoundError:
        print(f"{library:<20} Não encontrada / Not found")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 03 — Diagnóstico de bibliotecas de Machine Learning
# 03 — Machine Learning library diagnostics
# ============================================================

# Importar módulo para carregamento dinâmico de bibliotecas
# Import module for dynamic library loading
import importlib

# Definir módulos para verificação
# Define modules to check
modules = ["mlflow", "shap"]

# Testar a importação dos módulos
# Test module imports
for module in modules:
    try:
        package = importlib.import_module(module)

        print(f"Library / Biblioteca: {module}")
        print("Status: Disponível / Available")
        print(f"Version / Versão: {getattr(package, '__version__', 'N/A')}")

    except Exception as error:
        print(f"Library / Biblioteca: {module}")
        print("Status: Falha na importação / Import failed")
        print(f"Error / Erro: {type(error).__name__}: {error}")

    print("-" * 50)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 04 — Verificação dos esquemas do Lakehouse
# 04 — Lakehouse schema verification
# ============================================================

# Consultar os esquemas disponíveis
# Retrieve available schemas
schemas_df = spark.sql("SHOW SCHEMAS")

# Exibir os esquemas encontrados
# Display the available schemas
display(schemas_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 05 — Validação automatizada dos esquemas
# 05 — Automated schema validation
# ============================================================

# Definir os esquemas esperados
# Define expected schemas
expected_schemas = {
    "dbo", "bronze", "silver", "gold", "ml", "audit"
}

# Extrair os nomes dos esquemas disponíveis
# Extract available schema names
available_schemas = {
    row["namespace"].split(".")[-1]
    for row in schemas_df.collect()
}

# Identificar esquemas ausentes
# Identify missing schemas
missing_schemas = expected_schemas - available_schemas

# Validar a estrutura do Lakehouse
# Validate the Lakehouse structure
if missing_schemas:
    raise ValueError(
        f"Esquemas ausentes / Missing schemas: {sorted(missing_schemas)}"
    )

print("Validação concluída / Validation completed")
print(f"Esquemas esperados / Expected schemas: {len(expected_schemas)}")
print(f"Esquemas encontrados / Available schemas: {len(available_schemas)}")
print("Status: SUCCESS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 06 — Verificação dos arquivos de origem no OneLake
# 06 — Source file inspection in OneLake
# ============================================================

# Definir o diretório de origem
# Define the source directory
source_directory = "Files/raw/telco_customer_churn"

# Listar os arquivos disponíveis no diretório
# List available files in the directory
source_files = notebookutils.fs.ls(source_directory)

# Exibir as propriedades dos arquivos
# Display file properties
for file in source_files:
    print(f"Nome / Name: {file.name}")
    print(f"Tamanho / Size: {file.size} bytes")
    print(f"Caminho / Path: {file.path}")
    print("-" * 80)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 07 — Validação automatizada do arquivo de origem
# 07 — Automated source file validation
# ============================================================

# Definir o nome esperado do arquivo
# Define the expected file name
expected_file = "WA_Fn-UseC_-Telco-Customer-Churn.csv"

# Localizar o arquivo esperado
# Locate the expected file
matching_files = [
    file for file in source_files
    if file.name == expected_file
]

# Verificar a existência do arquivo
# Check file existence
if not matching_files:
    raise FileNotFoundError(
        f"Arquivo não encontrado / File not found: {expected_file}"
    )

# Recuperar os metadados do arquivo
# Retrieve file metadata
source_file = matching_files[0]

# Verificar se o arquivo está vazio
# Check whether the file is empty
if source_file.size == 0:
    raise ValueError(
        "Arquivo vazio / Empty file"
    )

# Construir o caminho relativo
# Build the relative path
source_path = f"{source_directory}/{expected_file}"

# Exibir o resultado da validação
# Display validation results
print(f"Arquivo / File: {source_file.name}")
print(f"Tamanho / Size: {source_file.size} bytes")
print(f"Caminho relativo / Relative path: {source_path}")
print("Status: SUCCESS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ---
# 
# ## PT-BR | Resultados da validação
# 
# O ambiente de execução foi verificado com sucesso para
# o início das atividades de Engenharia de Dados.
# 
# ### Verificações concluídas
# 
# - Identificação das versões do Python e Apache Spark.
# - Verificação das bibliotecas disponíveis.
# - Confirmação da disponibilidade do MLflow.
# - Validação da conexão com o Lakehouse.
# - Validação automatizada dos esquemas obrigatórios.
# - Verificação da existência e do tamanho do arquivo CSV.
# - Definição do caminho relativo do arquivo de origem.
# 
# ### Pendências técnicas
# 
# - Configurar e validar a biblioteca SHAP antes da
#   etapa de explicabilidade dos modelos.
# - Validar a estrutura e o conteúdo do dataset durante
#   a ingestão da camada Bronze.
# 
# ### Próximo notebook
# 
# `01_bronze_ingestion` — Ingestão e auditoria dos dados brutos.
# 
# ---
# 
# ## EN | Validation Results
# 
# The execution environment was successfully checked
# for the initial Data Engineering activities.
# 
# ### Completed Checks
# 
# - Identification of Python and Apache Spark versions.
# - Verification of available libraries.
# - Confirmation of MLflow availability.
# - Lakehouse connection validation.
# - Automated validation of required schemas.
# - Verification of source CSV file existence and size.
# - Definition of the relative source file path.
# 
# ### Technical Pending Items
# 
# - Configure and validate the SHAP library before
#   the model explainability stage.
# - Validate dataset structure and content during
#   Bronze layer ingestion.
# 
# ### Next Notebook
# 
# `01_bronze_ingestion` — Raw data ingestion and auditing.
# 
# ---

