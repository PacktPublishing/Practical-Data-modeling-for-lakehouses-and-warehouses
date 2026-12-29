-- bridge_customer_account: one row per customer, account, and period in the same role
-- Expected result: 5 rows.
USE CATALOG practical_data_modeling_ch2;

CREATE OR REPLACE TABLE business_vault.bridge_customer_account AS
WITH all_roles AS (
  SELECT * FROM raw_vault.sat_customer_account_omnifin
  UNION ALL
  SELECT * FROM raw_vault.sat_customer_account_fintech
),
latest_correction AS (
  SELECT *
  FROM all_roles
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY customer_hk, account_hk, applied_dts
    ORDER BY load_dts DESC) = 1
),
periods AS (
  SELECT
    customer_hk,
    account_hk,
    holder_role,
    applied_dts AS effective_from,
    COALESCE(
      LEAD(applied_dts) OVER (
        PARTITION BY customer_hk, account_hk ORDER BY applied_dts),
      TIMESTAMP '9999-12-31 23:59:59') AS effective_to
  FROM latest_correction
)
SELECT
  i.master_customer_hk,
  hc.customer_bk AS customer_id,
  ha.account_hk,
  ha.account_bk AS account_id,
  p.holder_role,
  p.effective_from,
  p.effective_to
FROM raw_vault.link_customer_account lca
JOIN periods p
  ON lca.customer_hk = p.customer_hk AND lca.account_hk = p.account_hk
JOIN raw_vault.hub_account ha
  ON lca.account_hk = ha.account_hk
JOIN business_vault.customer_identity i
  ON lca.customer_hk = i.customer_hk
JOIN raw_vault.hub_customer hc
  ON i.master_customer_hk = hc.customer_hk
WHERE p.holder_role <> 'ENDED';
