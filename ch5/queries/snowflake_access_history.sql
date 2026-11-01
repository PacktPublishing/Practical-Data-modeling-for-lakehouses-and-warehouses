SELECT COUNT(*)                     AS queries,
       COUNT(DISTINCT ah.user_name) AS readers,
       MAX(ah.query_start_time)     AS last_read
FROM snowflake.account_usage.access_history ah,
     LATERAL FLATTEN(input => ah.base_objects_accessed) obj,
     LATERAL FLATTEN(input => obj.value:columns) col
WHERE obj.value:objectName::STRING = 'OMNIFIN.INFORMATION_MART.FACT_TRANSACTION'
  AND col.value:columnName::STRING = 'TRANSACTION_AMOUNT'
  AND ah.query_start_time >= DATEADD(day, -30, CURRENT_TIMESTAMP());