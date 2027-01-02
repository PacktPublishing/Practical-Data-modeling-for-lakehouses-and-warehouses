-- Day 1: who reads the payload of customer_transaction, and which fields. Dialect: Databricks SQL.
-- Both queries read what ran on your own workspace, so they can return no rows.
SELECT DISTINCT target_table_full_name, source_column_name
FROM system.access.column_lineage
WHERE source_table_full_name = 'omnifin.business_vault.customer_transaction'
  AND source_column_name     = 'payload'
  AND event_date >= current_date() - INTERVAL 90 DAYS;


SELECT path,
       count(DISTINCT executed_by) AS readers,
       count(*)                    AS queries
FROM (
  SELECT executed_by,
         explode(array_union(
           regexp_extract_all(statement_text, 'payload:([a-z_]+)', 1),
           regexp_extract_all(statement_text, '\\$\\.([a-z_]+)', 1))) AS path
  FROM system.query.history
  WHERE statement_text ILIKE '%business_vault.customer_transaction%'
    AND start_time >= current_date() - INTERVAL 90 DAYS
    AND execution_status = 'FINISHED'
)
GROUP BY path
ORDER BY queries DESC;
