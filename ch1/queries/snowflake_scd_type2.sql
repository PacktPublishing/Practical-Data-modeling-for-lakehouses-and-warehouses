-- SCD Type 2 on Snowflake: stream + view + task
-- Run the three parts in order. Part 3 is a small example with expected results.
-- Role: run this script with SYSADMIN. The task needs the EXECUTE TASK privilege,
-- which SYSADMIN doesn't have by default. Grant it once, as ACCOUNTADMIN:
--   USE ROLE ACCOUNTADMIN;
--   GRANT EXECUTE TASK ON ACCOUNT TO ROLE SYSADMIN;
USE ROLE SYSADMIN;

-------------------------------------------------------------------------------
-- Part 1: Setup
-------------------------------------------------------------------------------

CREATE DATABASE IF NOT EXISTS practical_data_modeling_ch1;
USE DATABASE practical_data_modeling_ch1;
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS edw;

CREATE WAREHOUSE IF NOT EXISTS practical_data_modeling_wh
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    INITIALLY_SUSPENDED = TRUE;
USE WAREHOUSE practical_data_modeling_wh;



-------------------------------------------------------------------------------
-- Part 2: Tables, stream, view, and task
-------------------------------------------------------------------------------

-- Staging table

CREATE OR REPLACE TABLE stg.customer (
    customer_id          VARCHAR(20),       -- Natural key from core banking system
    full_name            VARCHAR(100),
    date_of_birth        DATE,
    home_city            VARCHAR(50),
    home_postal_code     VARCHAR(10),
    email_address        VARCHAR(100),
    phone_number         VARCHAR(20),
    income_band          VARCHAR(20),       -- e.g. '<30K','30K-60K','60K-100K','>100K'
    employment_status    VARCHAR(30),       -- 'Employed','Self-Employed','Retired','Unemployed'
    credit_risk_rating   VARCHAR(10),       -- 'Low','Medium','High' — re-assessed quarterly
    customer_segment     VARCHAR(20),       -- 'Retail','Premium','Private Banking'
    kyc_status           VARCHAR(20),       -- 'Verified','Pending','Expired' — for compliance
    last_updated_at      TIMESTAMP_NTZ      -- Watermark from the source system
);

-- Dim table

CREATE OR REPLACE TABLE edw.dim_customer (
    -- Surrogate key: Kimball-mandated, Snowflake auto-generates this
    customer_sk          NUMBER AUTOINCREMENT PRIMARY KEY,

    -- Natural key: ties back to the source system
    customer_id          VARCHAR(20),

    -- Customer attributes
    full_name            VARCHAR(100),
    date_of_birth        DATE,
    home_city            VARCHAR(50),
    home_postal_code     VARCHAR(10),
    email_address        VARCHAR(100),
    phone_number         VARCHAR(20),
    income_band          VARCHAR(20),
    employment_status    VARCHAR(30),
    credit_risk_rating   VARCHAR(10),
    customer_segment     VARCHAR(20),
    kyc_status           VARCHAR(20),

    -- SCD Type 2 tracking columns (Kimball naming conventions)
    effective_date       TIMESTAMP_NTZ,     -- When this version became active
    expiry_date          TIMESTAMP_NTZ,     -- When this version expired (9999-12-31 = still active)
    is_current           BOOLEAN,           -- TRUE = active record, FALSE = historical

    -- Audit
    row_created_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Stream table

CREATE OR REPLACE STREAM stg.customer_changes ON TABLE stg.customer;

-- Change data view

CREATE OR REPLACE VIEW stg.customer_change_data AS

-- New customers loaded for the first time
SELECT customer_id, full_name, date_of_birth, home_city, home_postal_code,
       email_address, phone_number, income_band, employment_status,
       credit_risk_rating, customer_segment, kyc_status,
       start_time, end_time, is_current, 'I' AS dml_type
FROM (
    SELECT customer_id, full_name, date_of_birth, home_city, home_postal_code,
           email_address, phone_number, income_band, employment_status,
           credit_risk_rating, customer_segment, kyc_status,
           last_updated_at AS start_time,
           LAG(last_updated_at) OVER (PARTITION BY customer_id ORDER BY last_updated_at DESC) AS end_time_raw,
           CASE WHEN end_time_raw IS NULL THEN '9999-12-31'::TIMESTAMP_NTZ ELSE end_time_raw END AS end_time,
           CASE WHEN end_time_raw IS NULL THEN TRUE ELSE FALSE END AS is_current
    FROM stg.customer_changes
    WHERE METADATA$ACTION = 'INSERT' AND METADATA$ISUPDATE = 'FALSE'
)

UNION

-- Updated customers: expire old row (U) + insert new version (I)
SELECT customer_id, full_name, date_of_birth, home_city, home_postal_code,
       email_address, phone_number, income_band, employment_status,
       credit_risk_rating, customer_segment, kyc_status,
       start_time, end_time, is_current, dml_type
FROM (
    SELECT customer_id, full_name, date_of_birth, home_city, home_postal_code,
           email_address, phone_number, income_band, employment_status,
           credit_risk_rating, customer_segment, kyc_status,
           last_updated_at AS start_time,
           LAG(last_updated_at) OVER (PARTITION BY customer_id ORDER BY last_updated_at DESC) AS end_time_raw,
           CASE WHEN end_time_raw IS NULL THEN '9999-12-31'::TIMESTAMP_NTZ ELSE end_time_raw END AS end_time,
           CASE WHEN end_time_raw IS NULL THEN TRUE ELSE FALSE END AS is_current,
           dml_type
    FROM (
        -- New version of the customer. An update that is not newer than the
        -- current version is skipped: it would leave no current row.
        SELECT sc.customer_id, sc.full_name, sc.date_of_birth, sc.home_city, sc.home_postal_code,
               sc.email_address, sc.phone_number, sc.income_band, sc.employment_status,
               sc.credit_risk_rating, sc.customer_segment, sc.kyc_status,
               sc.last_updated_at, 'I' AS dml_type
        FROM stg.customer_changes sc
        LEFT JOIN edw.dim_customer dc
          ON dc.customer_id = sc.customer_id AND dc.is_current = TRUE
        WHERE sc.METADATA$ACTION = 'INSERT' AND sc.METADATA$ISUPDATE = 'TRUE'
          AND (dc.customer_id IS NULL OR sc.last_updated_at > dc.effective_date)

        UNION

        -- Current version of the same customer, to be closed
        SELECT dc.customer_id, NULL, NULL, NULL, NULL, NULL, NULL,
               NULL, NULL, NULL, NULL, NULL,
               dc.effective_date, 'U' AS dml_type
        FROM edw.dim_customer dc
        INNER JOIN stg.customer_changes sc ON sc.customer_id = dc.customer_id
        WHERE sc.METADATA$ACTION = 'INSERT' AND sc.METADATA$ISUPDATE = 'TRUE'
          AND dc.is_current = TRUE
          AND sc.last_updated_at > dc.effective_date
    )
)

UNION

-- Closed/offboarded customers: logically expire their current row
-- The stream doesn't say when the customer left, so expiry_date is the time of the
-- load (system time), not the time the change happened in the business
SELECT dc.customer_id, NULL, NULL, NULL, NULL, NULL, NULL,
       NULL, NULL, NULL, NULL, NULL,
       dc.effective_date, CURRENT_TIMESTAMP()::TIMESTAMP_NTZ, FALSE, 'D'
FROM edw.dim_customer dc
INNER JOIN stg.customer_changes sc ON dc.customer_id = sc.customer_id
WHERE sc.METADATA$ACTION = 'DELETE'
  AND sc.METADATA$ISUPDATE = 'FALSE'
  AND dc.is_current = TRUE;


-- Stream task edw.load_dim_customer

CREATE OR REPLACE TASK edw.load_dim_customer
    WAREHOUSE = practical_data_modeling_wh
    SCHEDULE  = '1 minute'
    WHEN system$stream_has_data('stg.customer_changes')
AS

MERGE INTO edw.dim_customer dc
USING stg.customer_change_data cd
    ON dc.customer_id  = cd.customer_id
   AND dc.effective_date = cd.start_time

-- Expire the old version of a changed customer
WHEN MATCHED AND cd.dml_type = 'U' THEN UPDATE
    SET dc.expiry_date = cd.end_time,
        dc.is_current  = FALSE

-- Logically close a customer who has left the bank
WHEN MATCHED AND cd.dml_type = 'D' THEN UPDATE
    SET dc.expiry_date = cd.end_time,
        dc.is_current  = FALSE

-- Insert a new customer or a new version of an existing customer
-- customer_sk is intentionally omitted — AUTOINCREMENT generates it
WHEN NOT MATCHED AND cd.dml_type = 'I' THEN INSERT
    (customer_id, full_name, date_of_birth, home_city, home_postal_code,
     email_address, phone_number, income_band, employment_status,
     credit_risk_rating, customer_segment, kyc_status,
     effective_date, expiry_date, is_current)
VALUES
    (cd.customer_id, cd.full_name, cd.date_of_birth, cd.home_city, cd.home_postal_code,
     cd.email_address, cd.phone_number, cd.income_band, cd.employment_status,
     cd.credit_risk_rating, cd.customer_segment, cd.kyc_status,
     cd.start_time, cd.end_time, cd.is_current);


-------------------------------------------------------------------------------
-- Part 3: Example with one customer
-- The task is created suspended, so we start each run ourselves. Don't change the
-- customer again before the run: the stream would return only the net change.
--
-- If the dimension doesn't change, check the last run:
--   SELECT state, error_message
--   FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'LOAD_DIM_CUSTOMER'))
--   ORDER BY scheduled_time DESC LIMIT 1;
-------------------------------------------------------------------------------

-- Step 1: a new customer arrives

INSERT INTO stg.customer
VALUES ('CUS-12345', 'Alex Martin', '1985-09-14', 'London', '11201',
        'alex.martin@example.com', '+1 555-016-4720', '30K-60K', 'Employed',
        'Low', 'Retail', 'Verified', '2024-06-03 09:30:00');

-- Expected: one row, dml_type = I
SELECT customer_id, home_city, start_time, end_time, is_current, dml_type
FROM stg.customer_change_data
ORDER BY start_time;

-- AWAIT makes the command return only when the run has finished
EXECUTE TASK edw.load_dim_customer AWAIT;

-- Expected: one current version, in London
SELECT customer_sk, customer_id, home_city, effective_date, expiry_date, is_current
FROM edw.dim_customer
WHERE customer_id = 'CUS-12345'
ORDER BY effective_date;

-- Step 2: the customer moves to Paris

UPDATE stg.customer
SET home_city        = 'Paris',
    home_postal_code = '90012',
    last_updated_at  = '2026-03-16 14:05:00'
WHERE customer_id = 'CUS-12345';

-- Expected: two rows. U closes the London version, I creates the Paris version
SELECT customer_id, home_city, start_time, end_time, is_current, dml_type
FROM stg.customer_change_data
ORDER BY start_time;

-- AWAIT makes the command return only when the run has finished
EXECUTE TASK edw.load_dim_customer AWAIT;

-- Expected: London closed on 2026-03-16 14:05:00, Paris current
SELECT customer_sk, customer_id, home_city, effective_date, expiry_date, is_current
FROM edw.dim_customer
WHERE customer_id = 'CUS-12345'
ORDER BY effective_date;

-- Step 3: the customer leaves the bank

DELETE FROM stg.customer WHERE customer_id = 'CUS-12345';

-- Expected: one row, dml_type = D
SELECT customer_id, home_city, start_time, end_time, is_current, dml_type
FROM stg.customer_change_data
ORDER BY start_time;

-- AWAIT makes the command return only when the run has finished
EXECUTE TASK edw.load_dim_customer AWAIT;

-- Expected: two closed versions, no current one
SELECT customer_sk, customer_id, home_city, effective_date, expiry_date, is_current
FROM edw.dim_customer
WHERE customer_id = 'CUS-12345'
ORDER BY effective_date;

-- Clean up
-- DROP DATABASE practical_data_modeling_ch1;
-- DROP WAREHOUSE practical_data_modeling_wh;