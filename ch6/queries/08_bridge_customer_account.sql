-- Bridge table between customers and accounts, with one row per customer, account, and period in the same role.
-- Dialect: Databricks SQL. Run it before each load of customer_transaction.
-- It needs the Raw Vault and Business Vault tables of Chapters 2, 4, and 5, which the sample data doesn't create.
-- It is the bridge of Chapter 2 (ch2/queries/06_bridge_customer_account.sql), with two changes:
--   1. master_customer_hk comes from the same-as link of Chapter 4, and no longer from the crosswalk
--   2. customer_hk, the key of the source, is kept, because the data zone is attached to it
CREATE OR REPLACE TABLE omnifin.business_vault.bridge_customer_account AS
WITH latest_match AS (
  SELECT l.master_customer_hk, l.duplicate_customer_hk, s.match_status
  FROM omnifin.business_vault.sal_customer l
  JOIN omnifin.business_vault.sat_sal_customer_match s
    ON l.sal_customer_hk = s.sal_customer_hk
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY s.sal_customer_hk ORDER BY s.applied_dts DESC, s.load_dts DESC) = 1
),
all_roles AS (
  SELECT customer_hk, account_hk, applied_dts, load_dts, holder_role
  FROM omnifin.raw_vault.sat_customer_account_omnifin
  UNION ALL
  SELECT customer_hk, account_hk, applied_dts, load_dts, holder_role
  FROM omnifin.raw_vault.sat_customer_account_fintech
),
latest_correction AS (
  SELECT *
  FROM all_roles
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY customer_hk, account_hk, applied_dts ORDER BY load_dts DESC) = 1
),
periods AS (
  SELECT customer_hk, account_hk, holder_role,
         applied_dts AS effective_from,
         coalesce(lead(applied_dts) OVER (
                    PARTITION BY customer_hk, account_hk ORDER BY applied_dts),
                  TIMESTAMP '9999-12-31 23:59:59') AS effective_to
  FROM latest_correction
)
SELECT p.customer_hk,
       coalesce(m.master_customer_hk, p.customer_hk) AS master_customer_hk,
       p.account_hk,
       p.holder_role,
       p.effective_from,
       p.effective_to
FROM periods p
LEFT JOIN latest_match m
  ON  m.duplicate_customer_hk = p.customer_hk
  AND m.match_status = 'MATCHED'
WHERE p.holder_role <> 'ENDED';
