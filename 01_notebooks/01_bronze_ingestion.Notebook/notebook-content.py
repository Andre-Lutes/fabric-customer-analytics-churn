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

# # 01 — Bronze Ingestion | Ingestão da Camada Bronze
# 
# ## Customer Analytics & Churn Prediction
# 
# **Platform / Plataforma:** Microsoft Fabric  
# **Lakehouse:** lh_customer_churn  
# **Language / Linguagem:** PySpark (Python)  
# **Architecture / Arquitetura:** Medallion  
# **Layer / Camada:** Bronze  
# **Author / Autor:** André Lutes Galvão  
# 
# ---
# 
# ## PT-BR | Objetivo
# 
# Implementar a ingestão em lote dos dados brutos do dataset
# IBM Telco Customer Churn na camada Bronze do Lakehouse,
# preservando os valores originais e garantindo rastreabilidade,
# validação estrutural e controle de processamento.
# 
# ### Escopo
# 
# - Configurar os parâmetros de ingestão.
# - Validar a disponibilidade do arquivo de origem.
# - Definir explicitamente o esquema das colunas como texto.
# - Realizar a leitura do arquivo CSV utilizando PySpark.
# - Validar a estrutura e a quantidade de registros.
# - Identificar valores ausentes e identificadores duplicados.
# - Adicionar metadados de ingestão e rastreabilidade.
# - Persistir os dados em formato Delta Lake.
# - Registrar os resultados da ingestão para auditoria.
# - Controlar o reprocessamento dos dados.
# 
# ### Fonte de dados
# 
# - Dataset: IBM Telco Customer Churn
# - Formato: CSV
# - Registros esperados: 7.043
# - Colunas esperadas: 21
# - Granularidade esperada: um registro por cliente
# - Processamento: carga completa em lote
# 
# ### Tabelas de destino
# 
# - `bronze.customers`
# - `audit.ingestion_log`
# 
# ---
# 
# ## EN | Objective
# 
# Implement batch ingestion of raw data from the IBM Telco
# Customer Churn dataset into the Lakehouse Bronze layer,
# preserving original values and ensuring traceability,
# structural validation and processing control.
# 
# ### Scope
# 
# - Configure ingestion parameters.
# - Validate source file availability.
# - Explicitly define all source columns as strings.
# - Read the CSV file using PySpark.
# - Validate data structure and record count.
# - Identify missing values and duplicate identifiers.
# - Add ingestion and traceability metadata.
# - Persist data in Delta Lake format.
# - Log ingestion results for auditing.
# - Manage data reprocessing.
# 
# ### Data Source
# 
# - Dataset: IBM Telco Customer Churn
# - Format: CSV
# - Expected records: 7,043
# - Expected columns: 21
# - Expected granularity: one record per customer
# - Processing: full batch load
# 
# ### Target Tables
# 
# - `bronze.customers`
# - `audit.ingestion_log`
# 
# ---


# CELL ********************

# ============================================================
# 01 — Configuração dos parâmetros de ingestão
# 01 — Ingestion parameters configuration
# ============================================================

# Identificação do conjunto de dados
# Dataset identification
dataset_name = "telco_customer_churn"

# Configuração do arquivo de origem
# Source file configuration
source_directory = "Files/raw/telco_customer_churn"
source_file = "WA_Fn-UseC_-Telco-Customer-Churn.csv"
source_path = f"{source_directory}/{source_file}"

# Configuração das tabelas de destino
# Target tables configuration
bronze_table = "bronze.customers"
audit_table = "audit.ingestion_log"

# Configuração de leitura do CSV
# CSV reading configuration
csv_separator = ","
csv_encoding = "UTF-8"
csv_header = True

# Estrutura esperada do conjunto de dados
# Expected dataset structure
expected_columns = 21
expected_rows = 7043

# Estratégia de ingestão
# Ingestion strategy
load_type = "FULL"

# Exibir os parâmetros configurados
# Display configured parameters
print(f"Dataset: {dataset_name}")
print(f"Origem / Source: {source_path}")
print(f"Tabela Bronze / Bronze table: {bronze_table}")
print(f"Tabela de auditoria / Audit table: {audit_table}")
print(f"Tipo de carga / Load type: {load_type}")
print(f"Colunas esperadas / Expected columns: {expected_columns}")
print(f"Registros esperados / Expected rows: {expected_rows}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 02 — Validação do arquivo de origem
# 02 — Source file validation
# ============================================================

# Listar os arquivos disponíveis no diretório de origem
# List available files in the source directory
source_files = notebookutils.fs.ls(source_directory)

# Localizar o arquivo esperado
# Locate the expected file
matching_files = [
    file for file in source_files
    if file.name == source_file and file.isFile
]

# Verificar a existência do arquivo
# Check whether the file exists
if not matching_files:
    raise FileNotFoundError(
        f"Arquivo não encontrado / File not found: {source_path}"
    )

# Recuperar os metadados do arquivo
# Retrieve file metadata
source_metadata = matching_files[0]

# Verificar se o arquivo está vazio
# Check whether the file is empty
if source_metadata.size == 0:
    raise ValueError(
        "Arquivo vazio / Empty file"
    )

# Armazenar o tamanho para auditoria
# Store file size for auditing
source_file_size = source_metadata.size

# Exibir os resultados da validação
# Display validation results
print(f"Arquivo / File: {source_metadata.name}")
print(f"Tamanho / Size: {source_file_size} bytes")
print(f"Caminho / Path: {source_path}")
print("Status: SUCCESS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 03 — Definição explícita do esquema de origem
# 03 — Explicit source schema definition
# ============================================================

# Importar os tipos de dados do PySpark
# Import PySpark data types
from pyspark.sql.types import StructType, StructField, StringType

# Definir os nomes e a ordem esperada das colunas
# Define expected column names and order
expected_column_names = [
    "customerID",
    "gender",
    "SeniorCitizen",
    "Partner",
    "Dependents",
    "tenure",
    "PhoneService",
    "MultipleLines",
    "InternetService",
    "OnlineSecurity",
    "OnlineBackup",
    "DeviceProtection",
    "TechSupport",
    "StreamingTV",
    "StreamingMovies",
    "Contract",
    "PaperlessBilling",
    "PaymentMethod",
    "MonthlyCharges",
    "TotalCharges",
    "Churn"
]

# Validar a quantidade de colunas definidas
# Validate the number of defined columns
if len(expected_column_names) != expected_columns:
    raise ValueError(
        "Quantidade de colunas inválida / Invalid column count"
    )

# Verificar nomes de colunas duplicados
# Check for duplicate column names
if len(set(expected_column_names)) != len(expected_column_names):
    raise ValueError(
        "Colunas duplicadas / Duplicate columns"
    )

# Construir o esquema mantendo todas as colunas como texto
# Build the schema keeping all columns as strings
source_schema = StructType([
    StructField(column, StringType(), True)
    for column in expected_column_names
])

# Exibir o esquema definido
# Display the defined schema
for field in source_schema.fields:
    print(
        f"{field.name:<25} "
        f"{field.dataType.simpleString():<10} "
        f"Nullable: {field.nullable}"
    )

print("-" * 55)
print(f"Total de colunas / Total columns: {len(source_schema)}")
print("Status: SUCCESS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 04 — Validação do cabeçalho do arquivo CSV
# 04 — CSV file header validation
# ============================================================

# Importar a biblioteca de processamento de CSV
# Import the CSV processing library
import csv

# Recuperar a primeira linha do arquivo
# Retrieve the first line of the file
header_row = spark.read.text(source_path).first()

# Verificar a existência do cabeçalho
# Check whether the header exists
if header_row is None or not header_row.value.strip():
    raise ValueError(
        "Cabeçalho vazio / Empty header"
    )

# Interpretar o cabeçalho original do CSV
# Parse the original CSV header
actual_column_names = next(
    csv.reader(
        [header_row.value.lstrip("\ufeff")],
        delimiter=csv_separator
    )
)

# Identificar colunas ausentes
# Identify missing columns
missing_columns = sorted(
    set(expected_column_names) - set(actual_column_names)
)

# Identificar colunas adicionais
# Identify unexpected columns
unexpected_columns = sorted(
    set(actual_column_names) - set(expected_column_names)
)

# Identificar nomes duplicados
# Identify duplicate column names
duplicate_columns = sorted({
    column for column in actual_column_names
    if actual_column_names.count(column) > 1
})

# Verificar a ordem das colunas
# Check column order
column_order_matches = (
    actual_column_names == expected_column_names
)

# Exibir os resultados da validação
# Display validation results
print(f"Colunas esperadas / Expected columns: {expected_columns}")
print(f"Colunas encontradas / Actual columns: {len(actual_column_names)}")
print(f"Colunas ausentes / Missing columns: {missing_columns}")
print(f"Colunas adicionais / Unexpected columns: {unexpected_columns}")
print(f"Colunas duplicadas / Duplicate columns: {duplicate_columns}")
print(f"Ordem correta / Correct order: {column_order_matches}")

# Interromper a execução em caso de divergência
# Stop execution if a mismatch is detected
if not column_order_matches:
    raise ValueError(
        "Estrutura inválida / Invalid CSV structure"
    )

print("Status: SUCCESS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 05 — Leitura dos dados brutos
# 05 — Raw data ingestion
# ============================================================

# Ler o arquivo CSV utilizando o esquema explícito
# Read the CSV file using the explicit schema
df_raw = (
    spark.read
    .format("csv")
    .option("header", csv_header)
    .option("sep", csv_separator)
    .option("encoding", csv_encoding)
    .option("inferSchema", False)
    .option("enforceSchema", False)
    .option("mode", "FAILFAST")
    .option("ignoreLeadingWhiteSpace", False)
    .option("ignoreTrailingWhiteSpace", False)
    .schema(source_schema)
    .load(source_path)
)

# Exibir a estrutura do DataFrame
# Display the DataFrame schema
print("Esquema dos dados / Data schema")
df_raw.printSchema()

# Exibir uma amostra dos registros
# Display a sample of records
print("Amostra dos dados / Data sample")
display(df_raw.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 06 — Validação estrutural e volumétrica dos dados
# 06 — Data structure and volume validation
# ============================================================

# Obter a quantidade de registros e colunas
# Retrieve row and column counts
actual_rows = df_raw.count()
actual_columns = len(df_raw.columns)

# Verificar a correspondência do esquema
# Check schema consistency
schema_matches = df_raw.schema == source_schema

# Calcular as diferenças de volume
# Calculate volume differences
row_difference = actual_rows - expected_rows
column_difference = actual_columns - expected_columns

# Exibir os resultados da validação
# Display validation results
print("=" * 60)
print("Validação estrutural / Structural validation")
print("=" * 60)

print(f"Registros esperados / Expected rows: {expected_rows}")
print(f"Registros encontrados / Actual rows: {actual_rows}")
print(f"Diferença de registros / Row difference: {row_difference}")

print("-" * 60)

print(f"Colunas esperadas / Expected columns: {expected_columns}")
print(f"Colunas encontradas / Actual columns: {actual_columns}")
print(f"Diferença de colunas / Column difference: {column_difference}")

print("-" * 60)

print(f"Esquema correspondente / Schema matches: {schema_matches}")

# Verificar se o DataFrame está vazio
# Check whether the DataFrame is empty
if actual_rows == 0:
    raise ValueError(
        "DataFrame vazio / Empty DataFrame"
    )

# Validar a quantidade de registros
# Validate row count
if actual_rows != expected_rows:
    raise ValueError(
        f"Quantidade inesperada de registros / "
        f"Unexpected row count: {actual_rows}"
    )

# Validar a quantidade de colunas
# Validate column count
if actual_columns != expected_columns:
    raise ValueError(
        f"Quantidade inesperada de colunas / "
        f"Unexpected column count: {actual_columns}"
    )

# Validar o esquema do DataFrame
# Validate the DataFrame schema
if not schema_matches:
    raise ValueError(
        "Esquema incompatível / Schema mismatch"
    )

# Confirmar a conclusão da validação
# Confirm validation completion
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
# 07 — Análise de valores ausentes
# 07 — Missing values analysis
# ============================================================

# Importar funções do PySpark
# Import PySpark functions
from pyspark.sql import functions as F

# Construir as expressões de agregação
# Build aggregation expressions
quality_expressions = []

for column_name in df_raw.columns:

    column = F.col(column_name)

    # Contar valores nulos
    # Count null values
    quality_expressions.append(
        F.sum(
            F.when(column.isNull(), 1).otherwise(0)
        ).alias(f"{column_name}_null")
    )

    # Contar textos vazios
    # Count empty strings
    quality_expressions.append(
        F.sum(
            F.when(column == "", 1).otherwise(0)
        ).alias(f"{column_name}_empty")
    )

    # Contar valores contendo apenas espaços
    # Count whitespace-only values
    quality_expressions.append(
        F.sum(
            F.when(
                column.rlike(r"^\s+$"), 1
            ).otherwise(0)
        ).alias(f"{column_name}_blank")
    )

# Calcular as métricas em uma única agregação
# Calculate metrics in a single aggregation
quality_metrics = df_raw.agg(
    *quality_expressions
).first().asDict()

# Organizar os resultados por coluna
# Organize results by column
quality_results = []

for column_name in df_raw.columns:

    null_count = quality_metrics[f"{column_name}_null"]
    empty_count = quality_metrics[f"{column_name}_empty"]
    blank_count = quality_metrics[f"{column_name}_blank"]

    total_missing = null_count + empty_count + blank_count

    missing_percentage = round(
        (total_missing / actual_rows) * 100, 4
    )

    quality_results.append((
        column_name,
        null_count,
        empty_count,
        blank_count,
        total_missing,
        missing_percentage
    ))

# Criar o DataFrame de qualidade dos dados
# Create the data quality DataFrame
df_quality_profile = spark.createDataFrame(
    quality_results,
    [
        "column_name",
        "null_count",
        "empty_count",
        "blank_count",
        "total_missing",
        "missing_percentage"
    ]
)

# Exibir os resultados em ordem decrescente
# Display results in descending order
display(
    df_quality_profile.orderBy(
        F.desc("total_missing"),
        F.asc("column_name")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 08 — Validação da unicidade dos clientes
# 08 — Customer uniqueness validation
# ============================================================

# Identificar identificadores nulos ou em branco
# Identify null or blank customer identifiers
invalid_id_condition = (
    F.col("customerID").isNull() |
    F.col("customerID").rlike(r"^\s*$")
)

invalid_customer_ids = df_raw.filter(
    invalid_id_condition
).count()

# Selecionar os identificadores válidos
# Select valid customer identifiers
df_valid_ids = df_raw.filter(
    ~invalid_id_condition
)

# Contar os identificadores distintos
# Count distinct customer identifiers
distinct_customers = (
    df_valid_ids
    .select("customerID")
    .distinct()
    .count()
)

# Identificar clientes com registros duplicados
# Identify customers with duplicate records
df_duplicate_customers = (
    df_valid_ids
    .groupBy("customerID")
    .count()
    .filter(F.col("count") > 1)
)

# Contar os identificadores duplicados
# Count duplicated customer identifiers
duplicate_customer_ids = df_duplicate_customers.count()

# Calcular a quantidade de registros excedentes
# Calculate the number of excess records
duplicate_records = (
    actual_rows
    - invalid_customer_ids
    - distinct_customers
)

# Exibir os resultados da validação
# Display validation results
print("=" * 60)
print("Unicidade dos clientes / Customer uniqueness")
print("=" * 60)

print(f"Total de registros / Total rows: {actual_rows}")

print(
    f"Clientes distintos / Distinct customers: "
    f"{distinct_customers}"
)

print(
    f"IDs inválidos / Invalid IDs: "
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

# Exibir duplicidades, caso existam
# Display duplicates, if any
if duplicate_customer_ids > 0:
    display(df_duplicate_customers)

# Classificar o resultado da análise
# Classify the analysis result
print("=" * 60)

if invalid_customer_ids == 0 and duplicate_customer_ids == 0:
    print("Status: SUCCESS")
else:
    print("Status: WARNING")

print("=" * 60)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 09 — Metadados de ingestão e rastreabilidade
# 09 — Ingestion metadata and traceability
# ============================================================

# Importar bibliotecas padrão do Python
# Import Python standard libraries
from uuid import uuid4
from datetime import datetime, timezone

# Gerar um identificador único para a execução
# Generate a unique identifier for the execution
ingestion_id = str(uuid4())

# Registrar o momento da ingestão em UTC
# Record the ingestion timestamp in UTC
ingestion_timestamp = datetime.now(timezone.utc)

# Adicionar metadados técnicos ao DataFrame
# Add technical metadata to the DataFrame
df_bronze = (
    df_raw
    .withColumn(
        "_ingestion_id",
        F.lit(ingestion_id)
    )
    .withColumn(
        "_ingestion_timestamp",
        F.lit(ingestion_timestamp)
    )
    .withColumn(
        "_source_file",
        F.lit(source_file)
    )
    .withColumn(
        "_source_path",
        F.lit(source_path)
    )
    .withColumn(
        "_load_type",
        F.lit(load_type)
    )
)

# Exibir os metadados da execução
# Display execution metadata
print("=" * 60)
print("Metadados de ingestão / Ingestion metadata")
print("=" * 60)

print(f"ID da ingestão / Ingestion ID: {ingestion_id}")
print(f"Data UTC / UTC timestamp: {ingestion_timestamp}")
print(f"Arquivo / File: {source_file}")
print(f"Tipo de carga / Load type: {load_type}")

print("-" * 60)

print(f"Colunas originais / Original columns: {len(df_raw.columns)}")
print(f"Colunas Bronze / Bronze columns: {len(df_bronze.columns)}")

# Exibir uma amostra dos metadados
# Display a sample of metadata
display(
    df_bronze.select(
        "customerID",
        "_ingestion_id",
        "_ingestion_timestamp",
        "_source_file",
        "_source_path",
        "_load_type"
    ).limit(5)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 10 — Validação do DataFrame Bronze
# 10 — Bronze DataFrame validation
# ============================================================

# Definir as colunas técnicas esperadas
# Define expected technical columns
metadata_columns = [
    "_ingestion_id",
    "_ingestion_timestamp",
    "_source_file",
    "_source_path",
    "_load_type"
]

# Definir a estrutura esperada da camada Bronze
# Define the expected Bronze layer structure
expected_bronze_columns = (
    expected_column_names + metadata_columns
)

# Obter as dimensões do DataFrame Bronze
# Retrieve Bronze DataFrame dimensions
bronze_rows = df_bronze.count()
bronze_columns = len(df_bronze.columns)

# Validar os nomes e a ordem das colunas
# Validate column names and order
bronze_schema_matches = (
    df_bronze.columns == expected_bronze_columns
)

# Definir os metadados esperados para a execução
# Define expected metadata for the current execution
expected_metadata = {
    "_ingestion_id": ingestion_id,
    "_ingestion_timestamp": ingestion_timestamp,
    "_source_file": source_file,
    "_source_path": source_path,
    "_load_type": load_type
}

# Identificar registros com metadados inconsistentes
# Identify records with inconsistent metadata
metadata_is_valid = F.lit(True)

for column_name, expected_value in expected_metadata.items():
    metadata_is_valid = (
        metadata_is_valid
        & F.col(column_name).eqNullSafe(F.lit(expected_value))
    )

invalid_metadata_rows = (
    df_bronze
    .filter(~metadata_is_valid)
    .count()
)

# Exibir os resultados da validação
# Display validation results
print("=" * 60)
print("Validação Bronze / Bronze validation")
print("=" * 60)

print(f"Registros de origem / Source rows: {actual_rows}")
print(f"Registros Bronze / Bronze rows: {bronze_rows}")
print(f"Colunas originais / Original columns: {actual_columns}")
print(f"Colunas técnicas / Technical columns: {len(metadata_columns)}")
print(f"Total de colunas / Total columns: {bronze_columns}")
print(f"Estrutura correta / Correct structure: {bronze_schema_matches}")
print(f"Metadados inválidos / Invalid metadata rows: {invalid_metadata_rows}")

# Validar a quantidade de registros
# Validate row count
if bronze_rows != actual_rows:
    raise ValueError(
        "Divergência de registros / Row count mismatch"
    )

# Validar a estrutura da camada Bronze
# Validate Bronze layer structure
if not bronze_schema_matches:
    raise ValueError(
        "Estrutura Bronze inválida / Invalid Bronze structure"
    )

# Validar a consistência dos metadados
# Validate metadata consistency
if invalid_metadata_rows > 0:
    raise ValueError(
        "Metadados inconsistentes / Inconsistent metadata"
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
# 11 — Controle de reprocessamento e idempotência
# 11 — Reprocessing and idempotency control
# ============================================================

# Verificar a existência da tabela Bronze
# Check whether the Bronze table exists
bronze_table_exists = spark.catalog.tableExists(bronze_table)

# Inicializar as variáveis de controle
# Initialize control variables
existing_rows = 0
data_matches = None
ingestion_action = None

if not bronze_table_exists:

    # Definir a primeira carga
    # Define the initial load
    ingestion_action = "CREATE"

else:

    # Carregar a tabela Bronze existente
    # Load the existing Bronze table
    df_existing_bronze = spark.table(bronze_table)

    # Validar os nomes e tipos das colunas
    # Validate column names and data types
    if df_existing_bronze.dtypes != df_bronze.dtypes:
        raise ValueError(
            "Estrutura incompatível / Incompatible structure"
        )

    # Contar os registros existentes
    # Count existing records
    existing_rows = df_existing_bronze.count()

    # Selecionar somente as colunas originais
    # Select only original columns
    df_existing_data = df_existing_bronze.select(
        *expected_column_names
    )

    df_incoming_data = df_bronze.select(
        *expected_column_names
    )

    # Comparar os dados preservando as duplicidades
    # Compare data while preserving duplicates
    if existing_rows == bronze_rows:

        data_matches = (
            df_incoming_data
            .exceptAll(df_existing_data)
            .isEmpty()
            and
            df_existing_data
            .exceptAll(df_incoming_data)
            .isEmpty()
        )

    else:
        data_matches = False

    # Definir a ação de processamento
    # Define the processing action
    if data_matches:
        ingestion_action = "SKIP"
    else:
        ingestion_action = "UPDATE_REQUIRED"

# Exibir os resultados do controle
# Display control results
print("=" * 60)
print("Controle de reprocessamento / Reprocessing control")
print("=" * 60)

print(f"Tabela / Table: {bronze_table}")
print(f"Tabela existente / Table exists: {bronze_table_exists}")
print(f"Registros existentes / Existing rows: {existing_rows}")
print(f"Registros recebidos / Incoming rows: {bronze_rows}")
print(f"Dados correspondentes / Data matches: {data_matches}")
print(f"Ação de ingestão / Ingestion action: {ingestion_action}")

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
# 12 — Persistência dos dados na camada Bronze
# 12 — Bronze layer data persistence
# ============================================================

# Inicializar as variáveis de controle da gravação
# Initialize write control variables
write_status = None
rows_written = 0

# Processar a primeira carga
# Process the initial load
if ingestion_action == "CREATE":

    print("Criando tabela Bronze / Creating Bronze table")

    (
        df_bronze.write
        .format("delta")
        .mode("errorifexists")
        .saveAsTable(bronze_table)
    )

    write_status = "CREATED"
    rows_written = bronze_rows

# Ignorar cargas com dados idênticos
# Skip loads containing identical data
elif ingestion_action == "SKIP":

    print("Dados já processados / Data already processed")

    write_status = "SKIPPED"
    rows_written = 0

# Interromper a carga em caso de alteração nos dados
# Stop ingestion if source data has changed
elif ingestion_action == "UPDATE_REQUIRED":

    raise ValueError(
        "Alterações detectadas. Revisão necessária. / "
        "Changes detected. Review required."
    )

# Impedir ações de ingestão desconhecidas
# Prevent unknown ingestion actions
else:

    raise ValueError(
        f"Ação inválida / Invalid action: {ingestion_action}"
    )

# Exibir os resultados da operação
# Display operation results
print("=" * 60)
print("Persistência Bronze / Bronze persistence")
print("=" * 60)

print(f"Tabela / Table: {bronze_table}")
print(f"Formato / Format: DELTA")
print(f"Ação / Action: {ingestion_action}")
print(f"Status da gravação / Write status: {write_status}")
print(f"Registros enviados para gravação / Rows submitted: {rows_written}")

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
# 13 — Validação pós-gravação da camada Bronze
# 13 — Bronze layer post-write validation
# ============================================================

# Verificar a existência da tabela
# Check whether the table exists
if not spark.catalog.tableExists(bronze_table):
    raise ValueError(
        "Tabela não encontrada / Table not found"
    )

# Ler a tabela persistida no Lakehouse
# Read the persisted Lakehouse table
df_bronze_persisted = spark.table(bronze_table)

# Obter as dimensões da tabela persistida
# Retrieve persisted table dimensions
persisted_rows = df_bronze_persisted.count()
persisted_columns = len(df_bronze_persisted.columns)

# Validar os nomes e tipos das colunas
# Validate column names and data types
persisted_schema_matches = (
    df_bronze_persisted.dtypes == df_bronze.dtypes
)

if not persisted_schema_matches:
    raise ValueError(
        "Esquema persistido incompatível / "
        "Persisted schema mismatch"
    )

# Selecionar as colunas para reconciliação
# Select columns for reconciliation
comparison_columns = (
    expected_bronze_columns
    if write_status == "CREATED"
    else expected_column_names
)

# Preparar os dados para comparação
# Prepare data for comparison
df_expected = df_bronze.select(*comparison_columns)

df_persisted = df_bronze_persisted.select(
    *comparison_columns
)

# Identificar registros ausentes no destino
# Identify records missing from the target
missing_records = (
    df_expected
    .exceptAll(df_persisted)
    .count()
)

# Identificar registros adicionais no destino
# Identify unexpected records in the target
unexpected_records = (
    df_persisted
    .exceptAll(df_expected)
    .count()
)

# Calcular a diferença de registros
# Calculate the row count difference
persisted_row_difference = persisted_rows - bronze_rows

# Exibir os resultados da reconciliação
# Display reconciliation results
print("=" * 60)
print("Reconciliação de dados / Data reconciliation")
print("=" * 60)

print(f"Tabela / Table: {bronze_table}")
print(f"Registros esperados / Expected rows: {bronze_rows}")
print(f"Registros persistidos / Persisted rows: {persisted_rows}")
print(f"Diferença / Difference: {persisted_row_difference}")

print("-" * 60)

print(f"Colunas esperadas / Expected columns: {bronze_columns}")
print(f"Colunas persistidas / Persisted columns: {persisted_columns}")
print(f"Esquema correspondente / Schema matches: {persisted_schema_matches}")

print("-" * 60)

print(f"Registros ausentes / Missing records: {missing_records}")
print(f"Registros adicionais / Unexpected records: {unexpected_records}")
print(f"Colunas comparadas / Compared columns: {len(comparison_columns)}")

# Validar a integridade dos dados persistidos
# Validate persisted data integrity
if (
    persisted_rows != bronze_rows
    or persisted_columns != bronze_columns
    or missing_records > 0
    or unexpected_records > 0
):
    raise ValueError(
        "Falha na reconciliação / Data reconciliation failed"
    )

# Registrar o resultado da validação
# Record validation result
validation_status = "SUCCESS"

print("=" * 60)
print(f"Status: {validation_status}")
print("=" * 60)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 14 — Preparação do registro de auditoria
# 14 — Audit record preparation
# ============================================================

# Importar os tipos de dados necessários
# Import required data types
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType
)

# Registrar o momento da auditoria em UTC
# Record the audit timestamp in UTC
audit_timestamp = datetime.now(timezone.utc)

# Consolidar a quantidade de valores ausentes
# Consolidate the number of missing values
total_missing_values = sum(
    row[4] for row in quality_results
)

# Definir explicitamente o esquema de auditoria
# Explicitly define the audit schema
audit_schema = StructType([
    StructField("ingestion_id", StringType(), False),
    StructField("ingestion_timestamp", TimestampType(), False),
    StructField("audit_timestamp", TimestampType(), False),
    StructField("dataset_name", StringType(), False),
    StructField("source_file", StringType(), False),
    StructField("source_path", StringType(), False),
    StructField("source_file_size_bytes", LongType(), False),
    StructField("target_table", StringType(), False),
    StructField("load_type", StringType(), False),
    StructField("ingestion_action", StringType(), False),
    StructField("write_status", StringType(), False),
    StructField("source_rows", LongType(), False),
    StructField("rows_written", LongType(), False),
    StructField("persisted_rows", LongType(), False),
    StructField("source_columns", LongType(), False),
    StructField("target_columns", LongType(), False),
    StructField("distinct_customers", LongType(), False),
    StructField("invalid_customer_ids", LongType(), False),
    StructField("duplicate_customer_ids", LongType(), False),
    StructField("missing_values", LongType(), False),
    StructField("missing_records", LongType(), False),
    StructField("unexpected_records", LongType(), False),
    StructField("validation_status", StringType(), False)
])

# Construir o registro de auditoria
# Build the audit record
audit_record = [(
    ingestion_id,
    ingestion_timestamp,
    audit_timestamp,
    dataset_name,
    source_file,
    source_path,
    source_file_size,
    bronze_table,
    load_type,
    ingestion_action,
    write_status,
    actual_rows,
    rows_written,
    persisted_rows,
    actual_columns,
    persisted_columns,
    distinct_customers,
    invalid_customer_ids,
    duplicate_customer_ids,
    total_missing_values,
    missing_records,
    unexpected_records,
    validation_status
)]

# Criar o DataFrame de auditoria
# Create the audit DataFrame
df_audit_log = spark.createDataFrame(
    audit_record,
    schema=audit_schema
)

# Exibir o registro em formato vertical
# Display the record in vertical format
df_audit_log.show(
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
# 15 — Persistência do registro de auditoria
# 15 — Audit record persistence
# ============================================================

# Importar a API do Delta Lake
# Import the Delta Lake API
from delta.tables import DeltaTable

# Verificar a existência da tabela de auditoria
# Check whether the audit table exists
audit_table_exists = spark.catalog.tableExists(audit_table)

# Processar a primeira gravação
# Process the initial write
if not audit_table_exists:

    (
        df_audit_log.write
        .format("delta")
        .mode("errorifexists")
        .saveAsTable(audit_table)
    )

    audit_action = "TABLE_CREATED"

else:

    # Carregar a tabela Delta existente
    # Load the existing Delta table
    delta_audit = DeltaTable.forName(
        spark,
        audit_table
    )

    # Inserir somente execuções ainda não registradas
    # Insert only previously unregistered executions
    (
        delta_audit.alias("target")
        .merge(
            df_audit_log.alias("source"),
            "target.ingestion_id = source.ingestion_id"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    audit_action = "MERGE_COMPLETED"

# Ler a tabela de auditoria persistida
# Read the persisted audit table
df_audit_persisted = spark.table(audit_table)

# Validar o registro da execução atual
# Validate the current execution record
current_audit_record = (
    df_audit_persisted
    .filter(F.col("ingestion_id") == ingestion_id)
)

audit_record_count = current_audit_record.count()

# Garantir a unicidade do registro
# Ensure audit record uniqueness
if audit_record_count != 1:
    raise ValueError(
        "Registro de auditoria ausente ou duplicado / "
        "Missing or duplicate audit record"
    )

# Obter o total de registros históricos
# Retrieve the total number of historical records
total_audit_records = df_audit_persisted.count()

# Exibir os resultados da persistência
# Display persistence results
print("=" * 60)
print("Auditoria de ingestão / Ingestion audit")
print("=" * 60)

print(f"Tabela / Table: {audit_table}")
print(f"Formato / Format: DELTA")
print(f"Ação / Action: {audit_action}")
print(f"ID da ingestão / Ingestion ID: {ingestion_id}")

print("-" * 60)

print(
    f"Registros da execução / Execution records: "
    f"{audit_record_count}"
)

print(
    f"Total de registros históricos / Historical records: "
    f"{total_audit_records}"
)

print(
    f"Total de colunas / Total columns: "
    f"{len(df_audit_persisted.columns)}"
)

print("=" * 60)
print("Status: SUCCESS")
print("=" * 60)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ---
# 
# ## PT-BR | Resultados da ingestão Bronze
# 
# A ingestão dos dados do dataset IBM Telco Customer Churn
# foi concluída com sucesso na camada Bronze do Lakehouse,
# utilizando PySpark e Delta Lake.
# 
# ### Resultados da carga inicial
# 
# | Indicador | Resultado |
# |---|---:|
# | Registros de origem | 7.043 |
# | Registros persistidos | 7.043 |
# | Colunas originais | 21 |
# | Colunas técnicas | 5 |
# | Total de colunas | 26 |
# | Clientes distintos | 7.043 |
# | Identificadores inválidos | 0 |
# | Identificadores duplicados | 0 |
# | Valores ausentes | 11 |
# | Registros perdidos | 0 |
# | Registros adicionais | 0 |
# 
# ### Controles implementados
# 
# - Parametrização da ingestão.
# - Validação da disponibilidade do arquivo de origem.
# - Definição explícita do esquema de dados.
# - Validação do cabeçalho e da ordem das colunas.
# - Validação estrutural e volumétrica.
# - Análise de qualidade dos dados.
# - Verificação da unicidade dos clientes.
# - Inclusão de metadados de rastreabilidade.
# - Controle de reprocessamento e idempotência.
# - Persistência em formato Delta Lake.
# - Reconciliação dos dados após a gravação.
# - Registro histórico das execuções concluídas.
# 
# ### Qualidade dos dados
# 
# Foram identificados 11 registros contendo apenas espaços
# em branco na coluna `TotalCharges`, correspondendo a
# aproximadamente 0,1562% dos registros.
# 
# Os valores originais foram preservados na camada Bronze.
# A investigação e o tratamento dessas ocorrências serão
# realizados na camada Silver.
# 
# ### Teste de idempotência
# 
# Uma segunda execução com o mesmo arquivo de origem
# confirmou a preservação dos 7.043 registros, sem
# duplicação dos dados de negócio.
# 
# | Indicador | Primeira execução | Segunda execução |
# |---|---|---|
# | Ação | CREATE | SKIP |
# | Status da gravação | CREATED | SKIPPED |
# | Registros gravados | 7.043 | 0 |
# | Registros persistidos | 7.043 | 7.043 |
# | Registros históricos de auditoria | 1 | 2 |
# 
# ### Tabelas geradas
# 
# | Tabela | Finalidade |
# |---|---|
# | `bronze.customers` | Armazenamento dos dados brutos e metadados de ingestão |
# | `audit.ingestion_log` | Histórico e rastreabilidade das execuções de ingestão |
# 
# ### Limitações e melhorias futuras
# 
# - Implementar o registro automatizado de falhas.
# - Definir uma estratégia para alterações no arquivo de origem.
# - Integrar a execução ao pipeline de orquestração.
# 
# ### Próximo notebook
# 
# `02_silver_transformations` — Limpeza, padronização,
# conversão de tipos e tratamento da qualidade dos dados.
# 
# ---
# 
# ## EN | Bronze Ingestion Results
# 
# The ingestion of the IBM Telco Customer Churn dataset
# was successfully completed in the Bronze layer of the
# Lakehouse using PySpark and Delta Lake.
# 
# ### Initial Load Results
# 
# | Metric | Result |
# |---|---:|
# | Source rows | 7,043 |
# | Persisted rows | 7,043 |
# | Original columns | 21 |
# | Technical columns | 5 |
# | Total columns | 26 |
# | Distinct customers | 7,043 |
# | Invalid identifiers | 0 |
# | Duplicate identifiers | 0 |
# | Missing values | 11 |
# | Missing records | 0 |
# | Unexpected records | 0 |
# 
# ### Implemented Controls
# 
# - Ingestion parameterization.
# - Source file availability validation.
# - Explicit data schema definition.
# - Header and column order validation.
# - Structural and volume validation.
# - Data quality profiling.
# - Customer uniqueness verification.
# - Ingestion metadata and traceability.
# - Reprocessing and idempotency control.
# - Delta Lake persistence.
# - Post-write data reconciliation.
# - Historical logging of completed executions.
# 
# ### Data Quality
# 
# Eleven records containing only whitespace were identified
# in the `TotalCharges` column, representing approximately
# 0.1562% of the records.
# 
# The original values were preserved in the Bronze layer.
# These occurrences will be investigated and addressed
# in the Silver layer.
# 
# ### Idempotency Test
# 
# A second execution using the same source file confirmed
# that all 7,043 records were preserved without duplicating
# business data.
# 
# | Metric | First execution | Second execution |
# |---|---|---|
# | Action | CREATE | SKIP |
# | Write status | CREATED | SKIPPED |
# | Rows written | 7,043 | 0 |
# | Persisted rows | 7,043 | 7,043 |
# | Historical audit records | 1 | 2 |
# 
# ### Generated Tables
# 
# | Table | Purpose |
# |---|---|
# | `bronze.customers` | Raw data and ingestion metadata storage |
# | `audit.ingestion_log` | Ingestion execution history and traceability |
# 
# ### Limitations and Future Improvements
# 
# - Implement automated failure logging.
# - Define a strategy for source file changes.
# - Integrate execution into the orchestration pipeline.
# 
# ### Next Notebook
# 
# `02_silver_transformations` — Data cleansing,
# standardization, type conversion and data quality treatment.
# 
# ---

