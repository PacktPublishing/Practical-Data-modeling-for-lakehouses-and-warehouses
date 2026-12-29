-- customer_transaction: integration table of the Business Vault, one row per transaction, as of the time of the transaction
-- Expected result: 4 rows, 450.00 EUR in total.
USE CATALOG practical_data_modeling_ch2;
SET TIME ZONE 'UTC';

CREATE OR REPLACE TABLE business_vault.customer_transaction AS
WITH all_transactions AS (
  SELECT * FROM raw_vault.sat_transaction_omnifin
  UNION ALL
  SELECT * FROM raw_vault.sat_transaction_fintech
),
latest_sat AS (
  SELECT *
  FROM all_transactions
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY transaction_hk
    ORDER BY applied_dts DESC, load_dts DESC) = 1
)
SELECT
  ht.transaction_hk,
  ht.transaction_bk AS transaction_id,
  lat.account_hk,
  b.master_customer_hk,
  ls.transaction_timestamp,
  ls.value_date,
  ls.transaction_amount,
  ls.transaction_currency,
  ls.transaction_type,
  ls.channel,
  so.risk_rating AS risk_rating_at_transaction,
  ls.record_source,
  ls.applied_dts,
  ls.load_dts,
  CURRENT_TIMESTAMP() AS _bv_loaded_at
FROM raw_vault.hub_transaction ht
JOIN latest_sat ls
  ON ht.transaction_hk = ls.transaction_hk
JOIN raw_vault.link_account_transaction lat
  ON ht.transaction_hk = lat.transaction_hk
LEFT JOIN business_vault.bridge_customer_account b
  ON  lat.account_hk = b.account_hk
  AND b.holder_role = 'PRIMARY'
  AND ls.transaction_timestamp >= b.effective_from
  AND ls.transaction_timestamp < b.effective_to
LEFT JOIN business_vault.pit_customer p
  ON  b.master_customer_hk = p.master_customer_hk
  AND p.snapshot_date = CAST(ls.transaction_timestamp AS DATE)
LEFT JOIN raw_vault.sat_customer_omnifin so
  ON  so.customer_hk = p.sat_customer_omnifin_hk
  AND so.applied_dts = p.sat_customer_omnifin_adts
  AND so.load_dts = p.sat_customer_omnifin_ldts;
