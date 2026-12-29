-- Chapter 2 setup: schemas, tables, and sample rows. Dialect: Databricks SQL.
-- Run the scripts 00 to 10 on Databricks, in the order of their numbers, in the same session.
-- 11_information_mart_snowflake.sql runs on its own, in Snowflake.
-- Every script can be rerun: 00_setup.sql starts again from empty tables.
-- Everything goes into a catalog of its own, so the cleanup script can't touch your other data.
-- If this command is refused, create the catalog in Catalog Explorer with the same name, and run the script again.
CREATE CATALOG IF NOT EXISTS practical_data_modeling_ch2;
USE CATALOG practical_data_modeling_ch2;
SET TIME ZONE 'UTC';

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS raw_vault;
CREATE SCHEMA IF NOT EXISTS business_vault;

-------------------------------------------------------------------------------
-- Part 1: Staging tables. load_dts is stamped by our pipeline when a batch
-- starts to load. It is never a time that comes from the source.
-------------------------------------------------------------------------------
CREATE OR REPLACE TABLE staging.stg_customer_omnifin (
  customer_id       STRING,
  full_name         STRING,
  email             STRING,
  customer_segment  STRING,
  credit_limit      DECIMAL(18,2),
  date_of_birth     DATE,
  risk_rating       STRING,
  last_updated_at   TIMESTAMP,
  load_dts          TIMESTAMP
);

INSERT INTO staging.stg_customer_omnifin VALUES
  ('CUS-00461', 'Claire Martin', 'claire.martin@example.com', 'RETAIL',  10000.00, DATE '1984-03-12', 'LOW',    TIMESTAMP '2026-06-01 09:00:00', TIMESTAMP '2026-06-02 02:00:00'),
  ('CUS-00502', 'Paul Martin',   'paul.martin@example.com',   'RETAIL',   5000.00, DATE '1982-11-05', 'MEDIUM', TIMESTAMP '2026-06-01 09:00:00', TIMESTAMP '2026-06-02 02:00:00'),
  -- The rating goes up on June 10, and back to its first value on June 14
  ('CUS-00461', 'Claire Martin', 'claire.martin@example.com', 'RETAIL',  10000.00, DATE '1984-03-12', 'HIGH',   TIMESTAMP '2026-06-10 14:00:00', TIMESTAMP '2026-06-11 02:00:00'),
  ('CUS-00461', 'Claire Martin', 'claire.martin@example.com', 'RETAIL',  10000.00, DATE '1984-03-12', 'LOW',    TIMESTAMP '2026-06-14 11:00:00', TIMESTAMP '2026-06-15 02:00:00'),
  -- This change of June 17 arrives 48 hours late
  ('CUS-00461', 'Claire Martin', 'claire.martin@example.com', 'PREMIUM', 10000.00, DATE '1984-03-12', 'LOW',    TIMESTAMP '2026-06-17 10:00:00', TIMESTAMP '2026-06-20 02:00:00');

CREATE OR REPLACE TABLE staging.stg_kafka_customer_profile_changed (
  user_uuid          STRING,
  event_timestamp    TIMESTAMP,
  full_name          STRING,
  email_address      STRING,
  mobile_number      STRING,
  customer_tier      STRING,
  kyc_status         STRING,
  risk_score         DECIMAL(5,2),
  preferred_channel  STRING,
  load_dts           TIMESTAMP
);

INSERT INTO staging.stg_kafka_customer_profile_changed VALUES
  ('32cd1a7c-b8fd-462e-8f27-d6278264c761', TIMESTAMP '2026-06-01 10:00:00', 'Claire Martin', 'claire@example.com', '+33600000001', 'PLUS', 'VERIFIED', 12.50, 'APP',   TIMESTAMP '2026-06-01 10:01:00'),
  -- Two changes on the same day: first the phone number, then the channel
  ('32cd1a7c-b8fd-462e-8f27-d6278264c761', TIMESTAMP '2026-06-08 09:00:00', 'Claire Martin', 'claire@example.com', '+33600000002', 'PLUS', 'VERIFIED', 12.50, 'APP',   TIMESTAMP '2026-06-08 09:01:00'),
  ('32cd1a7c-b8fd-462e-8f27-d6278264c761', TIMESTAMP '2026-06-08 15:00:00', 'Claire Martin', 'claire@example.com', '+33600000002', 'PLUS', 'VERIFIED', 12.50, 'EMAIL', TIMESTAMP '2026-06-08 15:01:00'),
  -- An out-of-order event: it happened on June 5, but arrives on June 9
  ('32cd1a7c-b8fd-462e-8f27-d6278264c761', TIMESTAMP '2026-06-05 08:00:00', 'Claire Martin', 'claire@example.com', '+33600000001', 'PLUS', 'VERIFIED', 15.00, 'APP',   TIMESTAMP '2026-06-09 08:01:00'),
  -- A fintech customer that OmniFin doesn't know
  ('7b0e4c52-1f6a-4d0b-9a3e-5c8d2e91f004', TIMESTAMP '2026-06-03 12:00:00', 'Nora Diallo',   'nora@example.com',   '+33600000003', 'FREE', 'VERIFIED', 20.00, 'APP',   TIMESTAMP '2026-06-03 12:01:00');

-------------------------------------------------------------------------------
-- Part 2: Raw Vault tables. The customer tables are loaded by scripts 01 to 03.
-- hash keys and hash_diff are STRING everywhere (the hexadecimal text of SHA2).
-------------------------------------------------------------------------------
CREATE OR REPLACE TABLE raw_vault.hub_customer (
  customer_hk    STRING    NOT NULL,
  customer_bk    STRING    NOT NULL,
  load_dts       TIMESTAMP NOT NULL,
  record_source  STRING    NOT NULL
);

CREATE OR REPLACE TABLE raw_vault.sat_customer_omnifin (
  customer_hk       STRING    NOT NULL,
  applied_dts       TIMESTAMP NOT NULL,
  load_dts          TIMESTAMP NOT NULL,
  record_source     STRING    NOT NULL,
  hash_diff         STRING    NOT NULL,
  full_name         STRING,
  email             STRING,
  customer_segment  STRING,
  credit_limit      DECIMAL(18,2),
  date_of_birth     DATE,
  risk_rating       STRING
);

CREATE OR REPLACE TABLE raw_vault.sat_customer_fintech (
  customer_hk        STRING    NOT NULL,
  applied_dts        TIMESTAMP NOT NULL,
  load_dts           TIMESTAMP NOT NULL,
  record_source      STRING    NOT NULL,
  hash_diff          STRING    NOT NULL,
  full_name          STRING,
  email_address      STRING,
  mobile_number      STRING,
  customer_tier      STRING,
  kyc_status         STRING,
  risk_score         DECIMAL(5,2),
  preferred_channel  STRING
);

-- The account and transaction tables follow the same loading patterns.
-- To keep the example short, we fill them directly.
CREATE OR REPLACE TABLE raw_vault.hub_account AS
SELECT SHA2(account_bk, 256) AS account_hk, account_bk, load_dts, record_source
FROM VALUES
  ('ACC-1001', TIMESTAMP '2026-06-02 02:00:00', 'CORE_BANKING_SYSTEM'),
  ('FIN-2001', TIMESTAMP '2026-06-01 10:01:00', 'KAFKA:ACCOUNT.STATUS.CHANGED')
  AS t(account_bk, load_dts, record_source);

CREATE OR REPLACE TABLE raw_vault.link_customer_account AS
SELECT SHA2(UPPER(customer_bk), 256) AS customer_hk, SHA2(account_bk, 256) AS account_hk, load_dts, record_source
FROM VALUES
  ('CUS-00461', 'ACC-1001', TIMESTAMP '2026-06-02 02:00:00', 'CORE_BANKING_SYSTEM'),
  ('CUS-00502', 'ACC-1001', TIMESTAMP '2026-06-02 02:00:00', 'CORE_BANKING_SYSTEM'),
  ('32cd1a7c-b8fd-462e-8f27-d6278264c761', 'FIN-2001', TIMESTAMP '2026-06-01 10:01:00', 'KAFKA:ACCOUNT.STATUS.CHANGED')
  AS t(customer_bk, account_bk, load_dts, record_source);

-- The satellites of the link, one per source: which role the customer has on the account, and since when.
-- holder_role is PRIMARY, JOINT, or ENDED.
CREATE OR REPLACE TABLE raw_vault.sat_customer_account_omnifin AS
SELECT SHA2(UPPER(customer_bk), 256) AS customer_hk, SHA2(account_bk, 256) AS account_hk,
       applied_dts, load_dts, record_source, holder_role
FROM VALUES
  ('CUS-00461', 'ACC-1001', TIMESTAMP '2026-06-01 09:00:00', TIMESTAMP '2026-06-02 02:00:00', 'CORE_BANKING_SYSTEM', 'PRIMARY'),
  ('CUS-00502', 'ACC-1001', TIMESTAMP '2026-06-01 09:00:00', TIMESTAMP '2026-06-02 02:00:00', 'CORE_BANKING_SYSTEM', 'JOINT'),
  -- On June 15, the two holders of ACC-1001 swap roles
  ('CUS-00461', 'ACC-1001', TIMESTAMP '2026-06-15 09:00:00', TIMESTAMP '2026-06-16 02:00:00', 'CORE_BANKING_SYSTEM', 'JOINT'),
  ('CUS-00502', 'ACC-1001', TIMESTAMP '2026-06-15 09:00:00', TIMESTAMP '2026-06-16 02:00:00', 'CORE_BANKING_SYSTEM', 'PRIMARY')
  AS t(customer_bk, account_bk, applied_dts, load_dts, record_source, holder_role);

CREATE OR REPLACE TABLE raw_vault.sat_customer_account_fintech AS
SELECT SHA2(UPPER(customer_bk), 256) AS customer_hk, SHA2(account_bk, 256) AS account_hk,
       applied_dts, load_dts, record_source, holder_role
FROM VALUES
  ('32cd1a7c-b8fd-462e-8f27-d6278264c761', 'FIN-2001', TIMESTAMP '2026-06-01 10:00:00', TIMESTAMP '2026-06-01 10:01:00', 'KAFKA:ACCOUNT.STATUS.CHANGED', 'PRIMARY')
  AS t(customer_bk, account_bk, applied_dts, load_dts, record_source, holder_role);

-- The transactions, with one satellite per source as well
CREATE OR REPLACE TABLE raw_vault.sat_transaction_omnifin AS
SELECT SHA2(transaction_bk, 256) AS transaction_hk, transaction_timestamp AS applied_dts, load_dts, record_source,
       transaction_timestamp, value_date, CAST(transaction_amount AS DECIMAL(18,4)) AS transaction_amount,
       transaction_currency, transaction_type, channel
FROM VALUES
  ('TXN-1', TIMESTAMP '2026-06-12 15:00:00', DATE '2026-06-12', TIMESTAMP '2026-06-13 02:00:00', 'CORE_BANKING_SYSTEM', 100.00, 'EUR', 'PMT', 'BRANCH'),
  -- TXN-2 is paid on a Friday evening, so its value date is the next Monday. It also arrives 48 hours late.
  ('TXN-2', TIMESTAMP '2026-06-12 18:00:00', DATE '2026-06-15', TIMESTAMP '2026-06-15 02:00:00', 'CORE_BANKING_SYSTEM',  60.00, 'EUR', 'PMT', 'ATM'),
  ('TXN-4', TIMESTAMP '2026-06-18 11:00:00', DATE '2026-06-18', TIMESTAMP '2026-06-19 02:00:00', 'CORE_BANKING_SYSTEM', 250.00, 'EUR', 'TRF', 'BRANCH')
  AS t(transaction_bk, transaction_timestamp, value_date, load_dts, record_source, transaction_amount, transaction_currency, transaction_type, channel);

CREATE OR REPLACE TABLE raw_vault.sat_transaction_fintech AS
SELECT SHA2(transaction_bk, 256) AS transaction_hk, transaction_timestamp AS applied_dts, load_dts, record_source,
       transaction_timestamp, value_date, CAST(transaction_amount AS DECIMAL(18,4)) AS transaction_amount,
       transaction_currency, transaction_type, channel
FROM VALUES
  -- TXN-3 is paid on a Saturday
  ('TXN-3', TIMESTAMP '2026-06-13 20:30:00', DATE '2026-06-15', TIMESTAMP '2026-06-13 20:31:00', 'KAFKA:PAYMENTS.TRANSACTION.POSTED', 40.00, 'EUR', 'PMT', 'APP')
  AS t(transaction_bk, transaction_timestamp, value_date, load_dts, record_source, transaction_amount, transaction_currency, transaction_type, channel);

CREATE OR REPLACE TABLE raw_vault.hub_transaction AS
SELECT SHA2(transaction_bk, 256) AS transaction_hk, transaction_bk
FROM VALUES ('TXN-1'), ('TXN-2'), ('TXN-3'), ('TXN-4') AS t(transaction_bk);

CREATE OR REPLACE TABLE raw_vault.link_account_transaction AS
SELECT SHA2(account_bk, 256) AS account_hk, SHA2(transaction_bk, 256) AS transaction_hk
FROM VALUES
  ('ACC-1001', 'TXN-1'), ('ACC-1001', 'TXN-2'), ('FIN-2001', 'TXN-3'), ('ACC-1001', 'TXN-4')
  AS t(account_bk, transaction_bk);
