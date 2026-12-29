-- customer_current: integration table of the Business Vault, one row per master customer, current state
-- Expected result: 3 rows. CUS-00461 has both flags at true.
USE CATALOG practical_data_modeling_ch2;

CREATE OR REPLACE TABLE business_vault.customer_current AS
WITH last_snapshot AS (
  SELECT *
  FROM business_vault.pit_customer
  WHERE snapshot_date = (
    SELECT MAX(snapshot_date) FROM business_vault.pit_customer)
)
SELECT
  p.master_customer_hk,
  hc.customer_bk AS customer_id,
  COALESCE(so.full_name, sf.full_name) AS customer_name,
  COALESCE(so.email, sf.email_address) AS email,
  COALESCE(so.customer_segment, sf.customer_tier) AS customer_segment,
  so.credit_limit,
  so.date_of_birth,
  so.risk_rating AS regulatory_risk_rating,
  sf.mobile_number,
  sf.kyc_status,
  sf.risk_score AS ml_risk_score,
  sf.preferred_channel,
  so.customer_hk IS NOT NULL AS has_omnifin_record,
  sf.customer_hk IS NOT NULL AS has_fintech_record,
  CURRENT_TIMESTAMP() AS _bv_loaded_at
FROM last_snapshot p
JOIN raw_vault.hub_customer hc
  ON p.master_customer_hk = hc.customer_hk
LEFT JOIN raw_vault.sat_customer_omnifin so
  ON  so.customer_hk = p.sat_customer_omnifin_hk
  AND so.applied_dts = p.sat_customer_omnifin_adts
  AND so.load_dts = p.sat_customer_omnifin_ldts
LEFT JOIN raw_vault.sat_customer_fintech sf
  ON  sf.customer_hk = p.sat_customer_fintech_hk
  AND sf.applied_dts = p.sat_customer_fintech_adts
  AND sf.load_dts = p.sat_customer_fintech_ldts;
