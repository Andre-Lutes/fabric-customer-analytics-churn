# Customer Analytics & Churn Prediction

**Microsoft Fabric · PySpark · Delta Lake · SQL · MLflow · Power BI**  
Projeto independente de André Lutes Galvão · Independent portfolio project

[Português](#pt-br) · [English](#english) · [Power BI PDF](docs/customer-churn.pdf) · [SQL](sql/post_pipeline_validation.sql)

![Clientes, cancelamentos e permanência | Customers, cancellations and tenure](docs/overview.png)

## PT-BR

**Quais clientes priorizar em uma campanha de retenção?** Na base IBM Telco Customer Churn, 1.869 dos 7.043 clientes cancelaram o serviço (26,54%). Entre clientes com contrato mensal, a taxa chegou a 42,7%, contra 11,3% nos contratos anuais e 2,8% nos bienais.

O tipo de contrato teve a maior associação com o churn entre as variáveis categóricas avaliadas (V de Cramér de 0,4101). A mediana de permanência foi de 10 meses entre quem cancelou e 38 meses entre quem permaneceu (delta de Cliff de −0,4797). São associações observadas. Para medir o efeito de uma oferta de retenção, seria necessário testar a intervenção.

### O que o modelo identificou

Com limiar de 50%, a regressão logística sinalizou 283 clientes na amostra de teste. Desses, 189 cancelaram. O modelo deixou de identificar 180 dos 369 cancelamentos reais. O recall foi de 58,9% nos contratos mensais e zero nos anuais e bienais. Antes de usar o modelo em campanha, vale comparar limiares na validação considerando o custo de cada contato e dos cancelamentos perdidos.

### Como reproduzir

1. Crie ou vincule o Lakehouse `lh_customer_churn` no Fabric. Disponibilize o CSV original do IBM Telco Customer Churn em `Files/raw/telco_customer_churn/WA_Fn-UseC_-Telco-Customer-Churn.csv`. Execute o notebook 00 para preparar o ambiente.
2. Confira as referências dos notebooks no [pipeline](02_pipelines/pl_customer_churn.DataPipeline/pipeline-content.json). O pipeline executa 01 Bronze, 02 Silver e 04 Gold em sequência, após sucesso da etapa anterior. A Bronze ignora cargas idênticas e interrompe a ingestão se detectar alterações. O notebook 03 analisa a Silver separadamente.
3. Execute 05 e 06 separadamente para preparar os dados, treinar e registrar o modelo no MLflow. Confira a versão registrada antes de recarregá-la. A execução documentada usa a versão 1. O modelo recebe vetores já preparados.
4. Rode as [validações SQL](sql/post_pipeline_validation.sql) e confira o vínculo do modelo semântico com a Gold. Na execução de referência, as três camadas tinham 7.043 clientes distintos e as previsões cobriam 1.345. Não foram encontrados IDs nulos, duplicados ou sem correspondência nos cinco cruzamentos testados.

O Git guarda as definições do Fabric e os metadados de ML. Os dados, o histórico de execuções e o modelo treinado dependem do ambiente. O PDF permite consultar as três páginas sem acesso ao Fabric.

## English

**Which customers should a retention team prioritize?** In the IBM Telco Customer Churn dataset, 1,869 of 7,043 customers left (26.54%). Churn reached 42.7% for monthly contracts, compared with 11.3% for one-year and 2.8% for two-year contracts.

Contract type showed the strongest association with churn among the categorical variables tested (Cramér’s V of 0.4101). Median tenure was 10 months for customers who left and 38 months for those who stayed (Cliff’s delta of −0.4797). A controlled test would be needed to measure the impact of a retention offer.

### What the model detected

At a 50% threshold, logistic regression flagged 283 test customers, of whom 189 left. It missed 180 of the 369 actual cancellations. Recall reached 58.9% for monthly contracts and zero for both longer terms. Before launching a campaign, compare thresholds on validation data using the cost of outreach and missed cancellations.

### Reproducing the analysis

1. Create or attach the `lh_customer_churn` lakehouse in Fabric. Place the original IBM Telco Customer Churn CSV at `Files/raw/telco_customer_churn/WA_Fn-UseC_-Telco-Customer-Churn.csv`. Run notebook 00 to set up the environment.
2. Verify notebook references in the [pipeline](02_pipelines/pl_customer_churn.DataPipeline/pipeline-content.json). It runs 01 Bronze, 02 Silver and 04 Gold in sequence, each on success. Bronze skips identical loads and stops for review when the input changes. Run 03 separately for exploratory analysis on Silver.
3. Run 05 and 06 separately to prepare data, train the classifier and register it in MLflow. Check the registered version before loading it. The reference run uses version 1 and expects preprocessed vectors.
4. Run the [SQL checks](sql/post_pipeline_validation.sql) and verify the semantic model’s connection to Gold. Each layer held 7,043 distinct customers, with 1,345 test predictions. The checks found no null or duplicate IDs and no missing matches across five comparisons.

Git stores Fabric definitions and ML metadata. Data, run history and trained model artifacts depend on the environment. The PDF provides access to all three report pages without Fabric.

## Resultados de teste · Test results

Treino / Train **5,698** · Teste / Test **1,345** · Spark randomSplit **80/20**, seed **42**

| Real / Actual | Previsto / Predicted churn | Previsto / Predicted stay |
|---|---:|---:|
| Cancelou / Left | 189 | 180 |
| Permaneceu / Stayed | 94 | 882 |

| Accuracy | Precision | Recall | F1 | ROC-AUC |
|---:|---:|---:|---:|---:|
| 79.63% | 66.78% | 51.22% | 57.98% | 0.8390 |

![Perfil dos clientes | Customer profile](docs/profile.png)

![Previsão de churn | Churn prediction](docs/prediction.png)

## Código · Code

- [00_environment_setup](01_notebooks/00_environment_setup.Notebook/notebook-content.py)
- [01_bronze_ingestion](01_notebooks/01_bronze_ingestion.Notebook/notebook-content.py)
- [02_silver_transformations](01_notebooks/02_silver_transformations.Notebook/notebook-content.py)
- [03_exploratory_data_analysis](01_notebooks/03_exploratory_data_analysis.Notebook/notebook-content.py)
- [04_gold_transformations](01_notebooks/04_gold_transformations.Notebook/notebook-content.py)
- [05_ml_data_preparation](01_notebooks/05_ml_data_preparation.Notebook/notebook-content.py)
- [06_churn_prediction](01_notebooks/06_churn_prediction.Notebook/notebook-content.py)
- [Importar_Customer_Churn](01_notebooks/Importar_Customer_Churn.Notebook/notebook-content.py)

[17 medidas DAX / 17 DAX measures](sm_customer_churn.SemanticModel/definition/tables) · [Power BI](Customer%20Analytics%20%26%20Churn%20Prediction.Report)
