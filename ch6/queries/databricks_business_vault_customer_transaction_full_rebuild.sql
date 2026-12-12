CREATE OR REPLACE TABLE omnifin.business_vault.customer_transaction
CLUSTER BY (load_dts)
TBLPROPERTIES (
  'delta.universalFormat.enabledFormats' = 'iceberg',
  'delta.enableIcebergCompatV3'          = 'true'
)
AS
WITH latest_omnifin AS (
  SELECT *
  FROM omnifin.raw_vault.sat_transaction_omnifin
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY transaction_hk ORDER BY load_dts DESC) = 1
),
latest_fintech AS (
  SELECT *
  FROM omnifin.raw_vault.sat_transaction_fintech
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY transaction_hk ORDER BY load_dts DESC) = 1
),
latest_fx AS (
  SELECT transaction_hk, transaction_amount_eur
  FROM omnifin.business_vault.sat_transaction_fx
  WHERE record_source = 'FX_CONVERSION_V1'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY transaction_hk ORDER BY load_dts DESC) = 1
),
latest_match AS (
  SELECT l.master_customer_hk, l.duplicate_customer_hk, s.match_status
  FROM omnifin.business_vault.sal_customer l
  JOIN omnifin.business_vault.sat_sal_customer_match s
    ON l.sal_customer_hk = s.sal_customer_hk
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY s.sal_customer_hk ORDER BY s.load_dts DESC) = 1
),
latest_zone AS (
  SELECT customer_hk, data_zone
  FROM omnifin.business_vault.sat_customer_data_zone
  WHERE record_source = 'DATA_ZONE_V1'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY customer_hk ORDER BY load_dts DESC) = 1
),
transaction_owner AS (
  SELECT lat.transaction_hk,
         lat.account_hk,
         lca.customer_hk,
         coalesce(m.master_customer_hk, lca.customer_hk) AS master_customer_hk
  FROM omnifin.raw_vault.link_account_transaction lat
  JOIN omnifin.raw_vault.link_customer_account lca
    ON lca.account_hk = lat.account_hk
  LEFT JOIN latest_match m
    ON m.duplicate_customer_hk = lca.customer_hk
   AND m.match_status = 'MATCHED'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY lat.transaction_hk ORDER BY lca.load_dts) = 1
)
SELECT
  h.transaction_hk,
  h.transaction_bk                                           AS transaction_id,
  o.account_hk,
  o.customer_hk,
  o.master_customer_hk,
  coalesce(lo.transaction_type,     lf.transaction_type)     AS transaction_type,
  coalesce(lo.transaction_status,   lf.transaction_status)   AS transaction_status,
  coalesce(lo.value_date,           lf.value_date)           AS value_date,
  coalesce(lo.transaction_amount,   lf.transaction_amount)   AS transaction_amount,
  coalesce(lo.transaction_currency, lf.transaction_currency) AS transaction_currency,
  fx.transaction_amount_eur,
  coalesce(lo.channel,              lf.channel)              AS channel,
  z.data_zone,
  CASE WHEN o.account_hk IS NULL THEN 0 ELSE 1 END           AS record_valid_flag,
  coalesce(lo.record_source, lf.record_source)               AS record_source,
  coalesce(lo.load_dts,      lf.load_dts)                    AS load_dts,
  coalesce(lo.applied_dts,   lf.applied_dts)                 AS applied_dts,
  current_timestamp()                                        AS _bv_loaded_at
FROM omnifin.raw_vault.hub_transaction h
LEFT JOIN latest_omnifin    lo ON lo.transaction_hk = h.transaction_hk
LEFT JOIN latest_fintech    lf ON lf.transaction_hk = h.transaction_hk
LEFT JOIN latest_fx         fx ON fx.transaction_hk = h.transaction_hk
LEFT JOIN transaction_owner o  ON o.transaction_hk  = h.transaction_hk
LEFT JOIN latest_zone       z  ON z.customer_hk     = o.customer_hk;