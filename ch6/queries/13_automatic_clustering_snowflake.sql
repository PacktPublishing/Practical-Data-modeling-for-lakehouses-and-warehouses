-- Credits of Automatic Clustering over the last 30 days. Dialect: Snowflake SQL.
-- To run it on your own account, replace the database and the schema.
SELECT table_name,
       ROUND(SUM(credits_used), 1)               AS credits_30d,
       ROUND(SUM(num_rows_reclustered) / 1e9, 1) AS billion_rows_reclustered
FROM snowflake.account_usage.automatic_clustering_history
WHERE database_name = 'OMNIFIN'
  AND schema_name   = 'INFORMATION_MART'
  AND start_time   >= DATEADD(day, -30, CURRENT_TIMESTAMP())
GROUP BY table_name
ORDER BY credits_30d DESC;
