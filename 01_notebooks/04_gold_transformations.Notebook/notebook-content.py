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

# # 04 — Gold Transformations
# ## Customer Analytics & Churn Prediction
# 
# ---
# 
# ### 🇧🇷 Português
# 
# **Objetivo**
# 
# Transformar os dados tratados da camada Silver em indicadores
# de negócio para análise de clientes e cancelamentos.
# 
# **Fonte de dados**
# 
# - Lakehouse: `lh_customer_churn`
# - Tabela: `silver.customers`
# 
# **Principais atividades**
# 
# - Criar indicadores de clientes e churn.
# - Analisar cancelamentos por tipo de contrato.
# - Comparar taxas de churn por tempo de permanência.
# - Preparar tabelas analíticas para o Power BI.
# 
# **Pergunta de negócio**
# 
# Entre clientes com tempo de permanência semelhante,
# o churn ainda é maior nos contratos mensais?
# 
# ---
# 
# ### 🇺🇸 English
# 
# **Objective**
# 
# Transform cleaned Silver layer data into business indicators
# for customer and churn analysis.
# 
# **Data Source**
# 
# - Lakehouse: `lh_customer_churn`
# - Table: `silver.customers`
# 
# **Key Activities**
# 
# - Create customer and churn indicators.
# - Analyze churn by contract type.
# - Compare churn rates across tenure groups.
# - Prepare analytical tables for Power BI.
# 
# **Business Question**
# 
# Among customers with similar tenure, is churn still higher
# for month-to-month contracts?
# 
# ---
# 
# **Author:** André Lutes Galvão  
# **Platform:** Microsoft Fabric  
# **Architecture:** Medallion — Gold Layer


# CELL ********************

# ============================================================
# 02 — Leitura da camada Silver | Read Silver Layer
# ============================================================

# Importar funções do PySpark | Import PySpark functions
from pyspark.sql import functions as F

# Carregar tabela Silver | Load Silver table
df_silver = spark.table("silver.customers")

# Verificar quantidade de registros | Check row count
print(f"Total de registros: {df_silver.count()}")

# Verificar quantidade de colunas | Check column count
print(f"Total de colunas: {len(df_silver.columns)}")

# Visualizar os primeiros registros | Preview first rows
display(df_silver.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 03 — Faixas de permanência | Tenure groups
# ============================================================

# Criar faixas de permanência | Create tenure groups
df_gold = df_silver.withColumn(
    "tenure_group",
    F.when(F.col("tenure").between(0, 12), "01 - 0-12 months")
     .when(F.col("tenure").between(13, 24), "02 - 13-24 months")
     .when(F.col("tenure").between(25, 36), "03 - 25-36 months")
     .when(F.col("tenure").between(37, 48), "04 - 37-48 months")
     .when(F.col("tenure") >= 49, "05 - 49+ months")
     .otherwise("Unknown")
)

# Validar a classificação | Validate classification
display(
    df_gold.select(
        "customer_id",
        "contract",
        "tenure",
        "tenure_group"
    ).limit(10)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 04 — Indicadores de churn | Churn indicators
# ============================================================

# Agrupar clientes | Group customers
df_churn_summary = (
    df_gold
    .groupBy("tenure_group", "contract")
    .agg(
        # Total de clientes | Total customers
        F.count("*").alias("total_customers"),

        # Total de cancelamentos | Total churned customers
        F.sum(
            F.when(F.col("churn") == "Yes", 1).otherwise(0)
        ).alias("churned_customers")
    )

    # Taxa de churn | Churn rate
    .withColumn(
        "churn_rate_pct",
        F.round(
            (F.col("churned_customers") /
             F.col("total_customers")) * 100,
            2
        )
    )

    # Ordenar resultados | Sort results
    .orderBy("tenure_group", "contract")
)

# Exibir resultados | Display results
display(df_churn_summary)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 05 — Churn Analysis by Contract and Tenure
# 
# ### 🇧🇷 Português
# 
# **Principais resultados**
# 
# - Os contratos mensais apresentaram as maiores taxas de churn
#   em todas as cinco faixas de permanência.
# - Clientes com contratos mensais e até 12 meses de permanência
#   apresentaram churn de 51,35%.
# - Esse segmento concentrou 54,79% dos cancelamentos da base.
# - Contratos bienais apresentaram as menores taxas de churn
#   em todas as faixas analisadas.
# 
# **Conclusão de negócio**
# 
# O contrato mensal permanece associado a maiores taxas de
# cancelamento mesmo entre clientes com permanência semelhante.
# 
# Recomenda-se priorizar estratégias de retenção durante os
# primeiros 12 meses de relacionamento.
# 
# Os resultados indicam associação, sem estabelecer causalidade.
# 
# ---
# 
# ### 🇺🇸 English
# 
# **Key Findings**
# 
# - Month-to-month contracts showed the highest churn rates
#   across all five tenure groups.
# - Month-to-month customers with up to 12 months of tenure
#   had a churn rate of 51.35%.
# - This segment accounted for 54.79% of all cancellations.
# - Two-year contracts showed the lowest churn rates
#   across all tenure groups.
# 
# **Business Conclusion**
# 
# Month-to-month contracts remain associated with higher
# churn rates among customers with similar tenure.
# 
# Customer retention initiatives should prioritize the
# first 12 months of the customer relationship.
# 
# These findings indicate association without establishing
# causality.


# CELL ********************

# ============================================================
# 06 — Gravação da tabela Gold | Save Gold table
# ============================================================

# Definir tabela de destino | Define target table
gold_table = "gold.churn_by_contract_tenure"

# Impedir gravação vazia | Prevent empty writes
if df_churn_summary.isEmpty():
    raise ValueError("DataFrame vazio. Gravação interrompida.")

# Salvar em formato Delta | Save in Delta format
(
    df_churn_summary.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(gold_table)
)

# Confirmar gravação | Confirm successful write
print(f"Tabela gravada com sucesso: {gold_table}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 07 — Validação da tabela Gold | Gold table validation
# ============================================================

# Ler tabela gravada | Read saved table
df_gold_validation = spark.table(
    "gold.churn_by_contract_tenure"
)

# Validar indicadores | Validate indicators
df_validation = df_gold_validation.agg(
    F.count("*").alias("total_groups"),

    F.sum("total_customers").alias("total_customers"),

    F.sum("churned_customers").alias("total_churned"),

    F.round(
        F.sum("churned_customers") /
        F.sum("total_customers") * 100,
        2
    ).alias("overall_churn_rate_pct")
)

# Exibir resultados | Display results
display(df_validation)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 08 — Gold Layer Validation
# 
# ### 🇧🇷 Português
# 
# A tabela `gold.churn_by_contract_tenure` foi criada
# em formato Delta e validada após a gravação.
# 
# | Indicador | Resultado |
# |---|---:|
# | Grupos analíticos | 15 |
# | Total de clientes | 7.043 |
# | Total de cancelamentos | 1.869 |
# | Taxa geral de churn | 26,54% |
# 
# Os indicadores consolidados estão consistentes com
# os resultados da camada Silver.
# 
# A tabela está disponível para consumo analítico.
# 
# ---
# 
# ### 🇺🇸 English
# 
# The `gold.churn_by_contract_tenure` table was created
# in Delta format and validated after persistence.
# 
# | Indicator | Result |
# |---|---:|
# | Analytical groups | 15 |
# | Total customers | 7,043 |
# | Total churned customers | 1,869 |
# | Overall churn rate | 26.54% |
# 
# The aggregated indicators are consistent with
# the Silver layer results.
# 
# The table is available for analytical consumption.

# CELL ********************

# ============================================================
# 09 — Base analítica de clientes | Customer analytics dataset
# ============================================================

# Selecionar colunas de negócio | Select business columns
df_customer_analytics = df_gold.select(

    # Identificação | Identification
    "customer_id",

    # Perfil demográfico | Demographics
    "gender",
    "senior_citizen",
    "partner",
    "dependents",

    # Permanência | Tenure
    "tenure",
    "tenure_group",

    # Serviços | Services
    "phone_service",
    "multiple_lines",
    "internet_service",
    "online_security",
    "online_backup",
    "device_protection",
    "tech_support",
    "streaming_tv",
    "streaming_movies",

    # Contrato e pagamento | Contract and payment
    "contract",
    "paperless_billing",
    "payment_method",

    # Valores financeiros | Financial information
    "monthly_charges",
    "total_charges",

    # Cancelamento | Churn
    "churn"
)

# Verificar estrutura | Check structure
print(f"Total de registros: {df_customer_analytics.count()}")
print(f"Total de colunas: {len(df_customer_analytics.columns)}")

# Visualizar amostra | Preview sample
display(df_customer_analytics.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 10 — Gravação da base analítica | Save customer analytics
# ============================================================

# Definir tabela de destino | Define target table
customer_table = "gold.customer_analytics"

# Impedir gravação vazia | Prevent empty writes
if df_customer_analytics.isEmpty():
    raise ValueError("DataFrame vazio. Gravação interrompida.")

# Salvar em formato Delta | Save in Delta format
(
    df_customer_analytics.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(customer_table)
)

# Confirmar gravação | Confirm successful write
print(f"Tabela gravada com sucesso: {customer_table}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 11 — Validação da base analítica | Customer data validation
# ============================================================

# Ler tabela Gold | Read Gold table
df_customer_validation = spark.table(
    "gold.customer_analytics"
)

# Verificar quantidade de colunas | Check column count
print(f"Total de colunas: {len(df_customer_validation.columns)}")

# Validar indicadores | Validate indicators
df_customer_summary = df_customer_validation.agg(

    # Total de registros | Total records
    F.count("*").alias("total_records"),

    # Clientes distintos | Unique customers
    F.countDistinct("customer_id").alias("unique_customers"),

    # Total de cancelamentos | Total churned customers
    F.sum(
        F.when(F.col("churn") == "Yes", 1).otherwise(0)
    ).alias("total_churned"),

    # Taxa de churn | Churn rate
    F.round(
        F.avg(
            F.when(F.col("churn") == "Yes", 1).otherwise(0)
        ) * 100,
        2
    ).alias("churn_rate_pct")
)

# Exibir resultados | Display results
display(df_customer_summary)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 12 — Gold Layer Completion
# 
# ### 🇧🇷 Português
# 
# A camada Gold foi desenvolvida utilizando PySpark e Delta Lake
# no Microsoft Fabric, consolidando os dados da camada Silver
# em duas tabelas analíticas.
# 
# #### Tabelas produzidas
# 
# | Tabela | Registros | Finalidade |
# |---|---:|---|
# | gold.churn_by_contract_tenure | 15 | Indicadores de churn |
# | gold.customer_analytics | 7.043 | Análise individual de clientes |
# 
# #### Validações realizadas
# 
# - 7.043 clientes distintos.
# - 1.869 cancelamentos.
# - Taxa geral de churn de 26,54%.
# - Ausência de identificadores duplicados ou nulos.
# - Consistência dos indicadores entre Silver e Gold.
# - Proteção contra gravação de DataFrames vazios.
# - Teste de idempotência dos indicadores após reexecução.
# 
# #### Estratégia de processamento
# 
# Carga completa em formato Delta, utilizando o modo overwrite
# para permitir reexecuções sem acúmulo de registros.
# 
# As tabelas estão disponíveis para utilização nas próximas
# etapas de análise e Business Intelligence.
# 
# ---
# 
# ### 🇺🇸 English
# 
# The Gold layer was developed using PySpark and Delta Lake
# in Microsoft Fabric, transforming Silver layer data into
# two analytical tables.
# 
# #### Output Tables
# 
# | Table | Records | Purpose |
# |---|---:|---|
# | gold.churn_by_contract_tenure | 15 | Churn indicators |
# | gold.customer_analytics | 7,043 | Customer-level analytics |
# 
# #### Data Validation
# 
# - 7,043 unique customers.
# - 1,869 churned customers.
# - Overall churn rate of 26.54%.
# - No duplicate or null customer identifiers.
# - Consistent indicators across Silver and Gold layers.
# - Protection against empty DataFrame writes.
# - Indicator-level idempotency testing after re-execution.
# 
# #### Processing Strategy
# 
# Full refresh using Delta format and overwrite mode
# to support repeated executions without accumulating records.
# 
# The tables are available for subsequent analytics
# and Business Intelligence activities.
# 
# ---
# 
# **Status:** Completed  
# **Completion date:** 2026-12-21  
# **Author:** André Lutes Galvão

