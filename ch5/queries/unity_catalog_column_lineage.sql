SELECT target_table_full_name,
       target_column_name,
       entity_type,
       max(event_time) AS last_seen
FROM system.access.column_lineage
WHERE source_table_full_name = 'omnifin.business_vault.customer_transaction'
  AND source_column_name     = 'transaction_amount'
  AND event_date >= current_date() - INTERVAL 90 DAYS
GROUP BY ALL
ORDER BY target_table_full_name;