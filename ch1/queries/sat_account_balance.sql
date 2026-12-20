
-- SAT_ACCOUNT_BALANCE on Snowflake: staging table + stream + task
-- Run the three parts in order. Part 3 is a small example with expected results.
-- Role: run this script with SYSADMIN. It has no task, so it doesn't need
-- the EXECUTE TASK grant described in Technical requirements.
USE ROLE SYSADMIN;
 
-------------------------------------------------------------------------------
-- Part 1: Setup
-------------------------------------------------------------------------------
 
CREATE DATABASE IF NOT EXISTS practical_data_modeling_ch1;
USE DATABASE practical_data_modeling_ch1;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS raw_vault;

CREATE WAREHOUSE IF NOT EXISTS practical_data_modeling_wh
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    INITIALLY_SUSPENDED = TRUE;
USE WAREHOUSE practical_data_modeling_wh;

CREATE OR REPLACE TABLE raw_vault.sat_account_balance (
    account_hk          BINARY(20)     NOT NULL,
    load_dts            TIMESTAMP_NTZ  NOT NULL,
    record_source       VARCHAR(100)   NOT NULL,
    hashdiff            BINARY(20)     NOT NULL,
    balance_amount      NUMBER(18,2)   NOT NULL,
    available_balance   NUMBER(18,2)   NOT NULL,
    reserved_balance    NUMBER(18,2)   NOT NULL,
    balance_currency    VARCHAR(3)     NOT NULL,
    balance_timestamp   TIMESTAMP_NTZ  NOT NULL
);

-------------------------------------------------------------------------------
-- Part 2: Staging table, stream, and task
-------------------------------------------------------------------------------

-- The staging table loaded by Snowpipe from the Kafka account.status.changed topic.
-- Hash keys and HashDiff are computed here before the vault load.

CREATE OR REPLACE TABLE staging.account_balance_staging (
    account_id          VARCHAR(36)    NOT NULL,
    account_hk          BINARY(20)     NOT NULL,  -- SHA1_BINARY(UPPER(TRIM(account_id)))
    balance_hashdiff    BINARY(20)     NOT NULL,  -- SHA1_BINARY of the three balances and the currency, not the timestamp
    balance_amount      NUMBER(18,2)   NOT NULL,
    available_balance   NUMBER(18,2)   NOT NULL,
    reserved_balance    NUMBER(18,2)   NOT NULL,
    balance_currency    VARCHAR(3)     NOT NULL,
    balance_timestamp   TIMESTAMP_NTZ  NOT NULL,
    load_dts            TIMESTAMP_NTZ  NOT NULL,
    record_source       VARCHAR(100)   NOT NULL
);

-- Append-only stream because SAT_ACCOUNT_BALANCE is insert-only.
-- APPEND_ONLY = TRUE means the stream only tracks INSERT operations,
-- not UPDATEs or DELETEs on the staging table.
-- This is correct for a raw vault satellite source.

CREATE OR REPLACE STREAM staging.account_balance_stream
    ON TABLE staging.account_balance_staging
    APPEND_ONLY = TRUE;

-- The Task that polls the stream every minute
-- and loads new rows into SAT_ACCOUNT_BALANCE.

CREATE OR REPLACE TASK raw_vault.load_sat_account_balance
    WAREHOUSE = FINTECH_DV_MEDIUM        -- upgraded from XS three months ago
    SCHEDULE  = '1 MINUTE'
WHEN
    SYSTEM$STREAM_HAS_DATA('staging.account_balance_stream')
AS
INSERT INTO raw_vault.sat_account_balance (
    account_hk,
    load_dts,
    record_source,
    hashdiff,
    balance_amount,
    available_balance,
    reserved_balance,
    balance_currency,
    balance_timestamp
)
SELECT
    src.account_hk,
    src.load_dts,
    src.record_source,
    src.balance_hashdiff,
    src.balance_amount,
    src.available_balance,
    src.reserved_balance,
    src.balance_currency,
    src.balance_timestamp
FROM staging.account_balance_stream src
LEFT JOIN (
    SELECT
        account_hk,
        hashdiff
    FROM raw_vault.sat_account_balance
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY account_hk
        ORDER BY load_dts DESC, balance_timestamp DESC
    ) = 1
) latest
ON  src.account_hk = latest.account_hk
-- Keep a row only if it differs from the one just before it: the previous row of the
-- same batch if there is one, otherwise the latest row of the satellite. A new account
-- has neither, so its first row is always kept.
QUALIFY src.balance_hashdiff IS DISTINCT FROM COALESCE(
    LAG(src.balance_hashdiff) OVER (
        PARTITION BY src.account_hk
        ORDER BY src.load_dts, src.balance_timestamp
    ),
    latest.hashdiff
);

-------------------------------------------------------------------------------
-- Part 3: Example with three accounts
-- The INSERT statements replace Snowpipe and the Kafka topic. The task is created
-- suspended, so we start each run ourselves.
--
-- If the satellite doesn't change, check the last run:
--   SELECT state, error_message
--   FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'LOAD_SAT_ACCOUNT_BALANCE'))
--   ORDER BY scheduled_time DESC LIMIT 1;
-------------------------------------------------------------------------------

-- Step 1: the first balance of each account

INSERT INTO staging.account_balance_staging
SELECT
    account_id,
    SHA1_BINARY(UPPER(TRIM(account_id))),
    SHA1_BINARY(CONCAT_WS('||',
        balance_amount::NUMBER(18,2)::VARCHAR,
        available_balance::NUMBER(18,2)::VARCHAR,
        reserved_balance::NUMBER(18,2)::VARCHAR,
        balance_currency)),
    balance_amount,
    available_balance,
    reserved_balance,
    balance_currency,
    balance_timestamp::TIMESTAMP_NTZ,
    load_dts::TIMESTAMP_NTZ,
    'KAFKA:ACCOUNT.STATUS.CHANGED'
FROM (VALUES
    ('ACC-1001', 100.00, 100.00, 0.00, 'EUR', '2026-01-05 10:00:00', '2026-01-05 10:00:01'),
    ('ACC-1002', 250.00, 250.00, 0.00, 'EUR', '2026-01-05 10:00:00', '2026-01-05 10:00:01'),
    ('ACC-1003', 500.00, 500.00, 0.00, 'EUR', '2026-01-05 10:00:00', '2026-01-05 10:00:01')
) AS v (account_id, balance_amount, available_balance, reserved_balance,
        balance_currency, balance_timestamp, load_dts);

-- AWAIT makes the command return only when the run has finished
EXECUTE TASK raw_vault.load_sat_account_balance AWAIT;

-- Expected: one row per account
--   ACC-1001 | 100.00 | 2026-01-05 10:00:00 | 2026-01-05 10:00:01
--   ACC-1002 | 250.00 | 2026-01-05 10:00:00 | 2026-01-05 10:00:01
--   ACC-1003 | 500.00 | 2026-01-05 10:00:00 | 2026-01-05 10:00:01
SELECT a.account_id, s.balance_amount, s.balance_timestamp, s.load_dts
FROM raw_vault.sat_account_balance s
JOIN (SELECT DISTINCT account_id, account_hk FROM staging.account_balance_staging) a
  ON a.account_hk = s.account_hk
ORDER BY a.account_id, s.load_dts;

-- Step 2: one batch with three cases
--   ACC-1001 sends the same balance again: nothing to add
--   ACC-1002 goes down to 200, then back to 250: two new rows
--   ACC-1003 goes down to 450, and the event is delivered twice: one new row

INSERT INTO staging.account_balance_staging
SELECT
    account_id,
    SHA1_BINARY(UPPER(TRIM(account_id))),
    SHA1_BINARY(CONCAT_WS('||',
        balance_amount::NUMBER(18,2)::VARCHAR,
        available_balance::NUMBER(18,2)::VARCHAR,
        reserved_balance::NUMBER(18,2)::VARCHAR,
        balance_currency)),
    balance_amount,
    available_balance,
    reserved_balance,
    balance_currency,
    balance_timestamp::TIMESTAMP_NTZ,
    load_dts::TIMESTAMP_NTZ,
    'KAFKA:ACCOUNT.STATUS.CHANGED'
FROM (VALUES
    ('ACC-1001', 100.00, 100.00, 0.00, 'EUR', '2026-01-05 10:05:00', '2026-01-05 10:05:01'),
    ('ACC-1002', 200.00, 200.00, 0.00, 'EUR', '2026-01-05 10:05:00', '2026-01-05 10:05:01'),
    ('ACC-1002', 250.00, 250.00, 0.00, 'EUR', '2026-01-05 10:05:20', '2026-01-05 10:05:21'),
    ('ACC-1003', 450.00, 450.00, 0.00, 'EUR', '2026-01-05 10:05:10', '2026-01-05 10:05:11'),
    ('ACC-1003', 450.00, 450.00, 0.00, 'EUR', '2026-01-05 10:05:10', '2026-01-05 10:05:12')
) AS v (account_id, balance_amount, available_balance, reserved_balance,
        balance_currency, balance_timestamp, load_dts);

-- AWAIT makes the command return only when the run has finished
EXECUTE TASK raw_vault.load_sat_account_balance AWAIT;

-- Expected: one row for ACC-1001, three for ACC-1002, two for ACC-1003
--   ACC-1001 | 100.00 | 2026-01-05 10:00:00 | 2026-01-05 10:00:01
--   ACC-1002 | 250.00 | 2026-01-05 10:00:00 | 2026-01-05 10:00:01
--   ACC-1002 | 200.00 | 2026-01-05 10:05:00 | 2026-01-05 10:05:01
--   ACC-1002 | 250.00 | 2026-01-05 10:05:20 | 2026-01-05 10:05:21
--   ACC-1003 | 500.00 | 2026-01-05 10:00:00 | 2026-01-05 10:00:01
--   ACC-1003 | 450.00 | 2026-01-05 10:05:10 | 2026-01-05 10:05:11
SELECT a.account_id, s.balance_amount, s.balance_timestamp, s.load_dts
FROM raw_vault.sat_account_balance s
JOIN (SELECT DISTINCT account_id, account_hk FROM staging.account_balance_staging) a
  ON a.account_hk = s.account_hk
ORDER BY a.account_id, s.load_dts;

-- Clean up
-- DROP DATABASE practical_data_modeling_ch1;
-- DROP WAREHOUSE practical_data_modeling_wh;