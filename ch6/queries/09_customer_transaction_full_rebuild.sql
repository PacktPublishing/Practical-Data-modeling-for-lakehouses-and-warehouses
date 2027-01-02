-- The nightly full rebuild of customer_transaction, as it was before Day 10. Dialect: Databricks SQL.
-- Refresh the bridge first (08_bridge_customer_account.sql).
-- It needs the Raw Vault and Business Vault tables of Chapters 2, 4, and 5, which the sample data doesn't create.
SET TIME ZONE 'UTC';

CREATE OR REPLACE TABLE omnifin.business_vault.customer_transaction
CLUSTER BY (load_dts)
TBLPROPERTIES (
  'delta.universalFormat.enabledFormats' = 'iceberg',
  'delta.enableIcebergCompatV3'          = 'true'
)
AS
WITH latest_fintech AS (
  SELECT *
  FROM omnifin.raw_vault.sat_transaction_fintech
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY transaction_hk ORDER BY applied_dts DESC, load_dts DESC) = 1
),
latest_status AS (
  SELECT *
  FROM omnifin.raw_vault.sat_transaction_fintech_status
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY transaction_hk ORDER BY applied_dts DESC, load_dts DESC) = 1
),
latest_omnifin AS (
  SELECT *
  FROM omnifin.raw_vault.sat_transaction_omnifin
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY transaction_hk ORDER BY applied_dts DESC, load_dts DESC) = 1
),
latest_fx AS (
  SELECT transaction_hk, transaction_amount_eur
  FROM omnifin.business_vault.sat_transaction_fx
  WHERE record_source = 'FX_CONVERSION_V1'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY transaction_hk ORDER BY applied_dts DESC, load_dts DESC) = 1
),
latest_zone AS (
  SELECT customer_hk, data_zone
  FROM omnifin.business_vault.sat_customer_data_zone
  WHERE record_source = 'DATA_ZONE_V1'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY customer_hk ORDER BY applied_dts DESC, load_dts DESC) = 1
),
payment_time AS (
  SELECT transaction_hk, min(applied_dts) AS transaction_timestamp
  FROM (
    SELECT transaction_hk, applied_dts FROM omnifin.raw_vault.sat_transaction_omnifin
    UNION ALL
    SELECT transaction_hk, applied_dts FROM omnifin.raw_vault.sat_transaction_fintech
  )
  GROUP BY transaction_hk
),
transaction_owner AS (
  SELECT lat.transaction_hk,
         lat.account_hk,
         p.transaction_timestamp,
         b.customer_hk,
         b.master_customer_hk
  FROM omnifin.raw_vault.link_account_transaction lat
  JOIN payment_time p
    ON p.transaction_hk = lat.transaction_hk
  LEFT JOIN omnifin.business_vault.bridge_customer_account b
    ON  b.account_hk  = lat.account_hk
    AND b.holder_role = 'PRIMARY'
    AND p.transaction_timestamp >= b.effective_from
    AND p.transaction_timestamp <  b.effective_to
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY lat.transaction_hk ORDER BY b.effective_from DESC, b.customer_hk) = 1
),
rating_at_transaction AS (
  SELECT o.transaction_hk,
         max_by(s.risk_rating, struct(s.applied_dts, s.load_dts)) AS risk_rating
  FROM transaction_owner o
  JOIN omnifin.raw_vault.sat_customer_omnifin s
    ON  s.customer_hk = o.master_customer_hk
    AND s.applied_dts < date_trunc('DAY', o.transaction_timestamp) + INTERVAL 24 HOURS
    AND s.load_dts    < date_trunc('DAY', o.transaction_timestamp) + INTERVAL 27 HOURS
  GROUP BY o.transaction_hk
)
SELECT
  h.transaction_hk,
  h.transaction_bk                                           AS transaction_id,
  o.account_hk,
  o.customer_hk,
  o.master_customer_hk,
  p.transaction_timestamp,
  coalesce(lo.transaction_type,     lf.transaction_type)     AS transaction_type,
  coalesce(lo.transaction_status, ls.transaction_status,
           lf.transaction_status)                            AS transaction_status,
  coalesce(lo.value_date,           lf.value_date)           AS value_date,
  coalesce(lo.transaction_amount,   lf.transaction_amount)   AS transaction_amount,
  coalesce(lo.transaction_currency, lf.transaction_currency) AS transaction_currency,
  fx.transaction_amount_eur,
  coalesce(lo.channel,              lf.channel)              AS channel,
  z.data_zone,
  r.risk_rating                                              AS risk_rating_at_transaction,
  -- the payload fields promoted on Day 1 go here, and into the hash_diff
  CASE WHEN o.account_hk IS NULL THEN 0 ELSE 1 END           AS record_valid_flag,
  coalesce(lo.record_source, lf.record_source)               AS record_source,
  coalesce(lo.load_dts, greatest(lf.load_dts, ls.load_dts))  AS load_dts,
  coalesce(lo.applied_dts,
           greatest(lf.applied_dts, ls.applied_dts))         AS applied_dts,
  current_timestamp()                                        AS _bv_loaded_at
FROM omnifin.raw_vault.hub_transaction h
LEFT JOIN latest_omnifin        lo ON lo.transaction_hk = h.transaction_hk
LEFT JOIN latest_fintech        lf ON lf.transaction_hk = h.transaction_hk
LEFT JOIN latest_status         ls ON ls.transaction_hk = h.transaction_hk
LEFT JOIN latest_fx             fx ON fx.transaction_hk = h.transaction_hk
LEFT JOIN payment_time          p  ON p.transaction_hk  = h.transaction_hk
LEFT JOIN transaction_owner     o  ON o.transaction_hk  = h.transaction_hk
LEFT JOIN rating_at_transaction r  ON r.transaction_hk  = h.transaction_hk
LEFT JOIN latest_zone           z  ON z.customer_hk     = o.customer_hk;
