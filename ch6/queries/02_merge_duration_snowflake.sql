-- Duration of the fact_transaction MERGE of the last day. Dialect: Snowflake SQL.
-- To run it on your own account, replace the database, the warehouse, and the query tag.
SELECT start_time,
       ROUND(total_elapsed_time / 60000, 1)                            AS total_minutes,
       ROUND(execution_time / 60000, 1)                                AS execution_minutes,
       ROUND((queued_provisioning_time + queued_overload_time) / 60000, 1) AS queued_minutes
FROM TABLE(omnifin.information_schema.QUERY_HISTORY_BY_WAREHOUSE(
       WAREHOUSE_NAME       => 'WH_INFOMART_LOAD_M',
       END_TIME_RANGE_START => DATEADD(day, -1, CURRENT_TIMESTAMP()),
       RESULT_LIMIT         => 1000))
WHERE query_tag = 'dbt_fact_transaction'
  AND query_type = 'MERGE'
ORDER BY start_time;
