-- PT | Execute no ponto de extremidade SQL de lh_customer_churn após gerar as previsões.
-- EN | Run on the lh_customer_churn SQL endpoint after generating predictions.
-- PT | Referência desta execução: 7043, 7043, 7043, 1345. IDs nulos e repetidos: 0.
-- EN | Reference run: 7043, 7043, 7043, 1345. Null and duplicate IDs: 0.
SELECT 'bronze.customers' AS source_table, COUNT(*) AS row_count,
       COUNT(DISTINCT customerID) AS unique_customers,
       COUNT(*) - COUNT(customerID) AS null_ids,
       COUNT(customerID) - COUNT(DISTINCT customerID) AS duplicate_ids
FROM bronze.customers
UNION ALL
SELECT 'silver.customers' AS source_table, COUNT(*) AS row_count,
       COUNT(DISTINCT customer_id) AS unique_customers,
       COUNT(*) - COUNT(customer_id) AS null_ids,
       COUNT(customer_id) - COUNT(DISTINCT customer_id) AS duplicate_ids
FROM silver.customers
UNION ALL
SELECT 'gold.customer_analytics' AS source_table, COUNT(*) AS row_count,
       COUNT(DISTINCT customer_id) AS unique_customers,
       COUNT(*) - COUNT(customer_id) AS null_ids,
       COUNT(customer_id) - COUNT(DISTINCT customer_id) AS duplicate_ids
FROM gold.customer_analytics
UNION ALL
SELECT 'gold.churn_predictions' AS source_table, COUNT(*) AS row_count,
       COUNT(DISTINCT customer_id) AS unique_customers,
       COUNT(*) - COUNT(customer_id) AS null_ids,
       COUNT(customer_id) - COUNT(DISTINCT customer_id) AS duplicate_ids
FROM gold.churn_predictions;

-- PT | Esperado: zero ausências. As previsões cobrem apenas o teste.
-- EN | Expect zero missing IDs. Predictions cover only the test set.
SELECT 'bronze.customers' AS source_table, 'silver.customers' AS target_table,
       COUNT(*) AS missing_ids
FROM bronze.customers AS s
LEFT JOIN silver.customers AS t ON s.customerID = t.customer_id
WHERE t.customer_id IS NULL
UNION ALL
SELECT 'silver.customers' AS source_table, 'bronze.customers' AS target_table,
       COUNT(*) AS missing_ids
FROM silver.customers AS s
LEFT JOIN bronze.customers AS t ON s.customer_id = t.customerID
WHERE t.customerID IS NULL
UNION ALL
SELECT 'silver.customers' AS source_table, 'gold.customer_analytics' AS target_table,
       COUNT(*) AS missing_ids
FROM silver.customers AS s
LEFT JOIN gold.customer_analytics AS t ON s.customer_id = t.customer_id
WHERE t.customer_id IS NULL
UNION ALL
SELECT 'gold.customer_analytics' AS source_table, 'silver.customers' AS target_table,
       COUNT(*) AS missing_ids
FROM gold.customer_analytics AS s
LEFT JOIN silver.customers AS t ON s.customer_id = t.customer_id
WHERE t.customer_id IS NULL
UNION ALL
SELECT 'gold.churn_predictions' AS source_table, 'gold.customer_analytics' AS target_table,
       COUNT(*) AS missing_ids
FROM gold.churn_predictions AS s
LEFT JOIN gold.customer_analytics AS t ON s.customer_id = t.customer_id
WHERE t.customer_id IS NULL;
