-- The cost ledger, and the direct costs of Databricks for yesterday. Dialect: Databricks SQL.
-- It needs access to the schema system.billing.
CREATE SCHEMA IF NOT EXISTS omnifin.finops;

CREATE TABLE IF NOT EXISTS omnifin.finops.platform_consumer_cost (
  usage_date            DATE NOT NULL,
  consumer              STRING NOT NULL,
  cost_owner            STRING NOT NULL,
  platform              STRING NOT NULL,
  source_object         STRING NOT NULL,
  cost_type             STRING NOT NULL,
  amount_usd            DECIMAL(18,2) NOT NULL,
  load_dts              TIMESTAMP NOT NULL,
  record_source         STRING NOT NULL
)
CLUSTER BY (usage_date);

INSERT INTO omnifin.finops.platform_consumer_cost
REPLACE WHERE usage_date = current_date() - INTERVAL 1 DAY
  AND platform = 'DATABRICKS' AND cost_type IN ('DIRECT', 'UNATTRIBUTED')
SELECT u.usage_date,
       coalesce(u.custom_tags['consumer'],   'UNATTRIBUTED') AS consumer,
       coalesce(u.custom_tags['cost_owner'], 'UNATTRIBUTED') AS cost_owner,
       'DATABRICKS'                                          AS platform,
       coalesce(u.usage_metadata.job_id,
                u.usage_metadata.warehouse_id,
                u.billing_origin_product)                    AS source_object,
       CASE WHEN u.custom_tags['consumer'] IS NULL
            THEN 'UNATTRIBUTED' ELSE 'DIRECT' END            AS cost_type,
       round(sum(u.usage_quantity * p.pricing.effective_list.default), 2) AS amount_usd,
       current_timestamp()                                   AS load_dts,
       'system.billing.usage'                                AS record_source
FROM system.billing.usage u
JOIN system.billing.list_prices p
  ON  u.sku_name   = p.sku_name
  AND u.cloud      = p.cloud
  AND u.usage_unit = p.usage_unit
  AND u.usage_start_time >= p.price_start_time
  AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
WHERE u.usage_date = current_date() - INTERVAL 1 DAY
GROUP BY ALL;
