-- Size, duration, and estimated credits of each fact_transaction MERGE. Dialect: Snowflake SQL.
-- To run it on your own account, replace the database and the query tag.
SELECT CAST(start_time AS DATE) AS run_date,
       warehouse_size,
       ROUND(rows_inserted, 0) AS rows_inserted,
       ROUND(rows_updated, 0) AS rows_updated,
       ROUND(bytes_scanned / POWER(1024, 3), 1)   AS gb_scanned,
       ROUND(total_elapsed_time / 60000, 1)       AS minutes,
       ROUND(total_elapsed_time / 3600000
             * CASE UPPER(warehouse_size) WHEN 'MEDIUM' THEN 4 WHEN 'LARGE' THEN 8 END, 2) AS est_credits
FROM snowflake.account_usage.query_history
WHERE 0=0
  AND query_tag  = 'dbt_fact_transaction'
  AND query_type = 'MERGE'
  AND database_name = 'OMNIFIN'
ORDER BY start_time;
