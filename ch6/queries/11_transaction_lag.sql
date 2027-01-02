-- How many days after its value date a transaction still changes. Dialect: Databricks SQL.
-- It reads the last 30 days of load_dts, so the sample data of December 2026 may be too old for it.
SELECT CASE WHEN lag_days <= 3   THEN '0-3 days'
            WHEN lag_days <= 35  THEN '4-35 days'
            WHEN lag_days <= 120 THEN '36-120 days'
            ELSE 'more than 120 days' END AS lag_bucket,
       count(*)                           AS changed_transactions
FROM (
  SELECT datediff(to_date(load_dts), value_date) AS lag_days
  FROM omnifin.business_vault.customer_transaction
  WHERE load_dts >= current_date() - INTERVAL 30 DAYS
)
GROUP BY ALL
ORDER BY min(lag_days);
