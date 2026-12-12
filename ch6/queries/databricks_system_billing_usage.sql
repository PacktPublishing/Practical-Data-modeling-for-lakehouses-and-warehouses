SELECT u.usage_date,
       coalesce(u.custom_tags['consumer'],   'UNATTRIBUTED') AS consumer,
       coalesce(u.custom_tags['cost_owner'], 'UNATTRIBUTED') AS cost_owner,
       'DATABRICKS'                                          AS platform,
       coalesce(u.usage_metadata.job_id,
                u.usage_metadata.warehouse_id)               AS source_object,
       'DIRECT'                                              AS cost_type,
       round(sum(u.usage_quantity * p.pricing.effective_list.default), 2) AS amount_usd
FROM system.billing.usage u
JOIN system.billing.list_prices p
  ON  u.sku_name   = p.sku_name
  AND u.cloud      = p.cloud
  AND u.usage_unit = p.usage_unit
  AND u.usage_start_time >= p.price_start_time
  AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
WHERE u.usage_date = current_date() - INTERVAL 1 DAY
GROUP BY ALL;