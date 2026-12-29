-- Information Mart: dim_customer and fact_transaction. Dialect: Snowflake SQL.
-- Run this script in Snowflake, from top to bottom, in one session. The other scripts of this folder run on Databricks.
-- The two platforms don't need to be connected: Part 1 creates the two integration tables
-- by hand, with the rows that 07_customer_current.sql and 08_customer_transaction.sql return.
-- Everything goes into a database of its own. The last command, commented out, removes it.
USE ROLE SYSADMIN;
CREATE WAREHOUSE IF NOT EXISTS practical_data_modeling_wh
  WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 INITIALLY_SUSPENDED = TRUE;
USE WAREHOUSE practical_data_modeling_wh;
CREATE DATABASE IF NOT EXISTS practical_data_modeling_ch2;
USE DATABASE practical_data_modeling_ch2;
CREATE SCHEMA IF NOT EXISTS business_vault;
CREATE SCHEMA IF NOT EXISTS information_mart;
-- The days of this chapter are UTC days
ALTER SESSION SET TIMEZONE = 'UTC';

-------------------------------------------------------------------------------
-- Part 1: What Snowflake receives from Databricks
-------------------------------------------------------------------------------
CREATE OR REPLACE TABLE business_vault.customer_current AS
SELECT
  SHA2(UPPER(customer_id), 256) AS master_customer_hk,
  customer_id, customer_name, email, customer_segment,
  CAST(credit_limit AS NUMBER(18,2)) AS credit_limit,
  CAST(date_of_birth AS DATE) AS date_of_birth,
  regulatory_risk_rating, mobile_number, kyc_status,
  CAST(ml_risk_score AS NUMBER(5,2)) AS ml_risk_score,
  preferred_channel, has_omnifin_record, has_fintech_record,
  CURRENT_TIMESTAMP() AS _bv_loaded_at
FROM (VALUES
  ('7b0e4c52-1f6a-4d0b-9a3e-5c8d2e91f004', 'Nora Diallo', 'nora@example.com', 'FREE', NULL, NULL, NULL, '+33600000003', 'VERIFIED', 20.00, 'APP', FALSE, TRUE),
  ('CUS-00461', 'Claire Martin', 'claire.martin@example.com', 'PREMIUM', 10000.00, '1984-03-12', 'LOW', '+33600000002', 'VERIFIED', 12.50, 'EMAIL', TRUE, TRUE),
  ('CUS-00502', 'Paul Martin', 'paul.martin@example.com', 'RETAIL', 5000.00, '1982-11-05', 'MEDIUM', NULL, NULL, NULL, NULL, TRUE, FALSE)
) AS t(customer_id, customer_name, email, customer_segment, credit_limit, date_of_birth, regulatory_risk_rating, mobile_number, kyc_status, ml_risk_score, preferred_channel, has_omnifin_record, has_fintech_record);

CREATE OR REPLACE TABLE business_vault.customer_transaction AS
SELECT
  SHA2(transaction_id, 256) AS transaction_hk,
  transaction_id,
  SHA2(account_id, 256) AS account_hk,
  SHA2(UPPER(customer_id), 256) AS master_customer_hk,
  CAST(transaction_timestamp AS TIMESTAMP_LTZ) AS transaction_timestamp,
  CAST(value_date AS DATE) AS value_date,
  CAST(transaction_amount AS NUMBER(18,4)) AS transaction_amount,
  transaction_currency, transaction_type, channel, risk_rating_at_transaction, record_source,
  CAST(applied_dts AS TIMESTAMP_LTZ) AS applied_dts,
  CAST(load_dts AS TIMESTAMP_LTZ) AS load_dts,
  CURRENT_TIMESTAMP() AS _bv_loaded_at
FROM (VALUES
  ('TXN-1', 'ACC-1001', 'CUS-00461', '2026-06-12 15:00:00', '2026-06-12', 100.00, 'EUR', 'PMT', 'BRANCH', 'HIGH', 'CORE_BANKING_SYSTEM', '2026-06-12 15:00:00', '2026-06-13 02:00:00'),
  ('TXN-2', 'ACC-1001', 'CUS-00461', '2026-06-12 18:00:00', '2026-06-15', 60.00, 'EUR', 'PMT', 'ATM', 'HIGH', 'CORE_BANKING_SYSTEM', '2026-06-12 18:00:00', '2026-06-15 02:00:00'),
  ('TXN-3', 'FIN-2001', 'CUS-00461', '2026-06-13 20:30:00', '2026-06-15', 40.00, 'EUR', 'PMT', 'APP', 'HIGH', 'KAFKA:PAYMENTS.TRANSACTION.POSTED', '2026-06-13 20:30:00', '2026-06-13 20:31:00'),
  ('TXN-4', 'ACC-1001', 'CUS-00502', '2026-06-18 11:00:00', '2026-06-18', 250.00, 'EUR', 'TRF', 'BRANCH', 'MEDIUM', 'CORE_BANKING_SYSTEM', '2026-06-18 11:00:00', '2026-06-19 02:00:00')
) AS t(transaction_id, account_id, customer_id, transaction_timestamp, value_date, transaction_amount, transaction_currency,
       transaction_type, channel, risk_rating_at_transaction, record_source, applied_dts, load_dts);

-- A dimension that the chapter doesn't print
CREATE OR REPLACE TABLE information_mart.dim_account AS
SELECT SHA2(account_id, 256) AS account_sk, account_id
FROM (VALUES ('ACC-1001'), ('FIN-2001')) AS t(account_id);

-------------------------------------------------------------------------------
-- Part 2: The star schema, as printed in the chapter
-------------------------------------------------------------------------------
-- dim_customer: one row per customer, current state. Expected result: 3 rows.
CREATE OR REPLACE TABLE information_mart.dim_customer AS
SELECT
  master_customer_hk AS customer_sk,
  customer_id,
  customer_name,
  email,
  customer_segment,
  credit_limit,
  date_of_birth,
  regulatory_risk_rating,
  mobile_number,
  kyc_status,
  ml_risk_score,
  preferred_channel,
  has_omnifin_record,
  has_fintech_record,
  CURRENT_TIMESTAMP() AS dw_insert_timestamp,
  'HYBRID_VAULT_TO_MART' AS dw_record_source
FROM business_vault.customer_current;

-- fact_transaction: one row per transaction. Expected result: 4 rows, 450.00 EUR in total.
CREATE OR REPLACE TABLE information_mart.fact_transaction AS
SELECT
  transaction_id,
  master_customer_hk AS customer_sk,
  account_hk AS account_sk,
  TO_NUMBER(TO_CHAR(value_date, 'YYYYMMDD')) AS date_id,
  transaction_timestamp,
  transaction_amount,
  transaction_currency,
  transaction_type,
  channel,
  risk_rating_at_transaction,
  load_dts >= DATEADD(HOUR, 27, DATE_TRUNC('DAY', transaction_timestamp))
    AS is_late_arriving,
  record_source,
  load_dts AS vault_load_timestamp
FROM business_vault.customer_transaction;

-------------------------------------------------------------------------------
-- Part 3: Checks. Every row must return PASS.
-------------------------------------------------------------------------------
SELECT check_id, check_name, CASE WHEN passed THEN 'PASS' ELSE 'FAIL' END AS result
FROM (
  SELECT 1 AS check_id, 'fact_transaction: one row per transaction, and no transaction is lost' AS check_name,
         COUNT(*) = COUNT(DISTINCT transaction_id) AND SUM(transaction_amount) = 450
         AND COUNT(*) = (SELECT COUNT(*) FROM business_vault.customer_transaction) AS passed
  FROM information_mart.fact_transaction
  UNION ALL
  SELECT 2, 'fact_transaction: every customer and every account exists in its dimension',
         COUNT(*) = COUNT(c.customer_sk) AND COUNT(*) = COUNT(a.account_sk)
  FROM information_mart.fact_transaction f
  LEFT JOIN information_mart.dim_customer c ON c.customer_sk = f.customer_sk
  LEFT JOIN information_mart.dim_account a ON a.account_sk = f.account_sk
  UNION ALL
  SELECT 3, 'fact_transaction: only the late batch is flagged, and date_id is the value date',
         SUM(CASE WHEN is_late_arriving THEN 1 ELSE 0 END) = 1
         AND SUM(CASE WHEN is_late_arriving AND transaction_id = 'TXN-2' AND date_id = 20260615 THEN 1 ELSE 0 END) = 1
  FROM information_mart.fact_transaction
  UNION ALL
  SELECT 4, 'dim_customer: one row per customer, and CUS-00461 has both sources',
         COUNT(*) = COUNT(DISTINCT customer_sk) AND COUNT(*) = 3
         AND SUM(CASE WHEN customer_id = 'CUS-00461' AND has_omnifin_record AND has_fintech_record THEN 1 ELSE 0 END) = 1
  FROM information_mart.dim_customer
) AS checks
ORDER BY check_id;

-- The rows of the table "The four transactions in fact_transaction, joined to dim_customer"
SELECT f.transaction_id, c.customer_id, a.account_id, f.transaction_amount,
       f.risk_rating_at_transaction, c.regulatory_risk_rating AS risk_rating_today, f.is_late_arriving
FROM information_mart.fact_transaction f
JOIN information_mart.dim_customer c ON c.customer_sk = f.customer_sk
JOIN information_mart.dim_account a ON a.account_sk = f.account_sk
ORDER BY f.transaction_id;

-- Cleanup:
-- DROP DATABASE IF EXISTS practical_data_modeling_ch2;
-- DROP WAREHOUSE IF EXISTS practical_data_modeling_wh;
