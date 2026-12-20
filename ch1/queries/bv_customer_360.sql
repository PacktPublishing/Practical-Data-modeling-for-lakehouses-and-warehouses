
-- Business Vault view BV_CUSTOMER_360 on Snowflake
-- Run the four parts in order. Part 4 shows the expected result.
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
CREATE SCHEMA IF NOT EXISTS raw_vault;
CREATE SCHEMA IF NOT EXISTS business_vault;

CREATE WAREHOUSE IF NOT EXISTS practical_data_modeling_wh
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    INITIALLY_SUSPENDED = TRUE;
USE WAREHOUSE practical_data_modeling_wh;

CREATE OR REPLACE TABLE raw_vault.hub_customer (
    customer_hk         BINARY(20)     NOT NULL,  -- SHA1_BINARY(UPPER(TRIM(customer_id)))
    customer_id         VARCHAR(36)    NOT NULL,  -- Business key: the fintech's UUID
    load_dts            TIMESTAMP_NTZ  NOT NULL,
    record_source       VARCHAR(100)   NOT NULL
);

CREATE OR REPLACE TABLE raw_vault.sat_customer_profile (
    customer_hk         BINARY(20)     NOT NULL,
    load_dts            TIMESTAMP_NTZ  NOT NULL,
    record_source       VARCHAR(100)   NOT NULL,
    hashdiff            BINARY(20)     NOT NULL,
    first_name          VARCHAR(50),
    last_name           VARCHAR(50),
    email_address       VARCHAR(100),
    phone_number        VARCHAR(20),
    date_of_birth       DATE,
    nationality         VARCHAR(2)
);

CREATE OR REPLACE TABLE raw_vault.sat_customer_kyc (
    customer_hk         BINARY(20)     NOT NULL,
    load_dts            TIMESTAMP_NTZ  NOT NULL,
    record_source       VARCHAR(100)   NOT NULL,
    hashdiff            BINARY(20)     NOT NULL,
    kyc_status          VARCHAR(20),
    kyc_tier            VARCHAR(20),
    document_type       VARCHAR(20),
    document_expiry     DATE,
    verified_by         VARCHAR(50),
    approval_ts         TIMESTAMP_NTZ
);

CREATE OR REPLACE TABLE raw_vault.sat_customer_risk (
    customer_hk         BINARY(20)     NOT NULL,
    load_dts            TIMESTAMP_NTZ  NOT NULL,
    record_source       VARCHAR(100)   NOT NULL,
    hashdiff            BINARY(20)     NOT NULL,
    risk_score          NUMBER(5,2),
    risk_tier           VARCHAR(10),
    model_version       VARCHAR(30),
    scoring_ts          TIMESTAMP_NTZ
);


-------------------------------------------------------------------------------
-- Part 2: Sample rows (invented customers)
-- They replace the Kafka events. Alice has two versions of her profile and of her
-- KYC status, Farid has no KYC yet, and Greta is approved but not scored.
-------------------------------------------------------------------------------

INSERT INTO raw_vault.hub_customer
SELECT
    SHA1_BINARY(UPPER(TRIM(customer_id))),
    customer_id,
    load_dts::TIMESTAMP_NTZ,
    'KAFKA:CUSTOMER.PROFILE.CHANGED'
FROM (VALUES
    ('8f14e45f-ceea-467f-a0e6-1b2c3d4e5f01', '2026-01-05 08:00:00'),
    ('c9f0f895-fb98-4b91-9a3d-1b2c3d4e5f02', '2026-01-05 08:00:00'),
    ('45c48cce-2e2d-4fbd-9b1a-1b2c3d4e5f03', '2026-01-05 08:00:00'),
    ('d3d94468-02a4-4259-955d-1b2c3d4e5f04', '2026-01-05 08:00:00'),
    ('6512bd43-d9ca-46a6-8e2f-1b2c3d4e5f05', '2026-01-05 08:00:00'),
    ('c20ad4d7-6fe9-4759-aa27-1b2c3d4e5f06', '2026-01-05 08:00:00'),
    ('c51ce410-c124-410e-8db5-1b2c3d4e5f07', '2026-01-05 08:00:00')
) AS v (customer_id, load_dts);

INSERT INTO raw_vault.sat_customer_profile
SELECT
    SHA1_BINARY(UPPER(TRIM(customer_id))),
    load_dts::TIMESTAMP_NTZ,
    'KAFKA:CUSTOMER.PROFILE.CHANGED',
    SHA1_BINARY(CONCAT_WS('||', first_name, last_name, email_address, phone_number, date_of_birth, nationality)),
    first_name,
    last_name,
    email_address,
    phone_number,
    date_of_birth::DATE,
    nationality
FROM (VALUES
    ('8f14e45f-ceea-467f-a0e6-1b2c3d4e5f01', '2026-01-05 08:00:00', 'Alice', 'Moreau', 'alice.moreau@example.com', '+33 1 99 00 10 01', '1991-02-11', 'FR'),
    ('c9f0f895-fb98-4b91-9a3d-1b2c3d4e5f02', '2026-01-05 08:00:00', 'Bruno', 'Keller', 'bruno.keller@example.com', '+33 1 99 00 10 02', '1984-07-30', 'FR'),
    ('45c48cce-2e2d-4fbd-9b1a-1b2c3d4e5f03', '2026-01-05 08:00:00', 'Chloe', 'Janssen', 'chloe.janssen@example.com', '+33 1 99 00 10 03', '1978-11-05', 'FR'),
    ('d3d94468-02a4-4259-955d-1b2c3d4e5f04', '2026-01-05 08:00:00', 'David', 'Rossi', 'david.rossi@example.com', '+33 1 99 00 10 04', '1996-05-19', 'FR'),
    ('6512bd43-d9ca-46a6-8e2f-1b2c3d4e5f05', '2026-01-05 08:00:00', 'Emilia', 'Novak', 'emilia.novak@example.com', '+33 1 99 00 10 05', '1989-09-23', 'FR'),
    ('c20ad4d7-6fe9-4759-aa27-1b2c3d4e5f06', '2026-01-05 08:00:00', 'Farid', 'Haddad', 'farid.haddad@example.com', '+33 1 99 00 10 06', '1993-12-02', 'FR'),
    ('c51ce410-c124-410e-8db5-1b2c3d4e5f07', '2026-01-05 08:00:00', 'Greta', 'Lind', 'greta.lind@example.com', '+33 1 99 00 10 07', '1987-04-14', 'FR'),
    ('8f14e45f-ceea-467f-a0e6-1b2c3d4e5f01', '2026-02-10 14:20:00', 'Alice', 'Moreau', 'alice.m@example.com', '+33 1 99 00 10 01', '1991-02-11', 'FR')
) AS v (customer_id, load_dts, first_name, last_name, email_address, phone_number, date_of_birth, nationality);

INSERT INTO raw_vault.sat_customer_kyc
SELECT
    SHA1_BINARY(UPPER(TRIM(customer_id))),
    load_dts::TIMESTAMP_NTZ,
    'KAFKA:CUSTOMER.KYC.CHANGED',
    SHA1_BINARY(CONCAT_WS('||', kyc_status, kyc_tier, document_type, document_expiry, verified_by, COALESCE(approval_ts, ''))),
    kyc_status,
    kyc_tier,
    document_type,
    document_expiry::DATE,
    verified_by,
    approval_ts::TIMESTAMP_NTZ
FROM (VALUES
    ('8f14e45f-ceea-467f-a0e6-1b2c3d4e5f01', '2026-01-05 09:00:00', 'IN_REVIEW', 'BASIC', 'PASSPORT', '2031-06-30', 'onboarding-service', NULL),
    ('8f14e45f-ceea-467f-a0e6-1b2c3d4e5f01', '2026-01-07 11:30:00', 'APPROVED', 'FULL', 'PASSPORT', '2031-06-30', 'kyc-analyst', '2026-01-07 11:29:00'),
    ('c9f0f895-fb98-4b91-9a3d-1b2c3d4e5f02', '2026-01-06 10:00:00', 'APPROVED', 'FULL', 'ID_CARD', '2030-03-31', 'kyc-analyst', '2026-01-06 09:59:00'),
    ('45c48cce-2e2d-4fbd-9b1a-1b2c3d4e5f03', '2026-01-06 10:00:00', 'APPROVED', 'FULL', 'ID_CARD', '2030-03-31', 'kyc-analyst', '2026-01-06 09:59:00'),
    ('d3d94468-02a4-4259-955d-1b2c3d4e5f04', '2026-01-06 10:00:00', 'IN_REVIEW', 'BASIC', 'ID_CARD', '2030-03-31', 'onboarding-service', NULL),
    ('6512bd43-d9ca-46a6-8e2f-1b2c3d4e5f05', '2026-01-06 10:00:00', 'REJECTED', 'BASIC', 'ID_CARD', '2030-03-31', 'kyc-analyst', NULL),
    ('c51ce410-c124-410e-8db5-1b2c3d4e5f07', '2026-01-06 10:00:00', 'APPROVED', 'FULL', 'ID_CARD', '2030-03-31', 'kyc-analyst', '2026-01-06 09:59:00')
) AS v (customer_id, load_dts, kyc_status, kyc_tier, document_type, document_expiry, verified_by, approval_ts);

INSERT INTO raw_vault.sat_customer_risk
SELECT
    SHA1_BINARY(UPPER(TRIM(customer_id))),
    load_dts::TIMESTAMP_NTZ,
    'KAFKA:CUSTOMER.RISK.CHANGED',
    SHA1_BINARY(CONCAT_WS('||', risk_score, risk_tier, model_version, scoring_ts)),
    risk_score::NUMBER(5,2),
    risk_tier,
    model_version,
    scoring_ts::TIMESTAMP_NTZ
FROM (VALUES
    ('8f14e45f-ceea-467f-a0e6-1b2c3d4e5f01', '2026-01-08 02:00:00', 12.5, 'LOW', 'risk-model-v1', '2026-01-08 01:55:00'),
    ('c9f0f895-fb98-4b91-9a3d-1b2c3d4e5f02', '2026-01-08 02:00:00', 48.0, 'MEDIUM', 'risk-model-v1', '2026-01-08 01:55:00'),
    ('45c48cce-2e2d-4fbd-9b1a-1b2c3d4e5f03', '2026-01-08 02:00:00', 83.25, 'HIGH', 'risk-model-v1', '2026-01-08 01:55:00'),
    ('d3d94468-02a4-4259-955d-1b2c3d4e5f04', '2026-01-08 02:00:00', 30.0, 'LOW', 'risk-model-v1', '2026-01-08 01:55:00'),
    ('6512bd43-d9ca-46a6-8e2f-1b2c3d4e5f05', '2026-01-08 02:00:00', 91.0, 'HIGH', 'risk-model-v1', '2026-01-08 01:55:00')
) AS v (customer_id, load_dts, risk_score, risk_tier, model_version, scoring_ts);

-------------------------------------------------------------------------------
-- Part 3: The view
-------------------------------------------------------------------------------

-- Business Vault view: BV_CUSTOMER_360
-- Joins HUB_CUSTOMER to its three current satellite records
-- and applies two business rules to derive composite attributes.
-- This is pure SQL logic — no physical storage, no pre-computation.

CREATE OR REPLACE VIEW business_vault.bv_customer_360 AS

WITH profile_current AS (
    -- Current record from SAT_CUSTOMER_PROFILE
    -- QUALIFY LEAD() IS NULL means: keep only the row
    -- that has no subsequent row for the same customer_hk.
    -- That row is by definition the most recent one.
    SELECT
        customer_hk,
        first_name,
        last_name,
        email_address,
        phone_number,
        date_of_birth,
        nationality,
        load_dts       AS profile_load_dts,
        hashdiff       AS profile_hashdiff
    FROM raw_vault.sat_customer_profile
    QUALIFY LEAD(load_dts) OVER (
        PARTITION BY customer_hk
        ORDER BY load_dts ASC
    ) IS NULL
),

kyc_current AS (
    -- Current record from SAT_CUSTOMER_KYC
    SELECT
        customer_hk,
        kyc_status,
        kyc_tier,
        document_type,
        document_expiry,
        verified_by,
        approval_ts,
        load_dts       AS kyc_load_dts,
        hashdiff       AS kyc_hashdiff
    FROM raw_vault.sat_customer_kyc
    QUALIFY LEAD(load_dts) OVER (
        PARTITION BY customer_hk
        ORDER BY load_dts ASC
    ) IS NULL
),

risk_current AS (
    -- Current record from SAT_CUSTOMER_RISK
    SELECT
        customer_hk,
        risk_score,
        risk_tier,
        model_version,
        scoring_ts,
        load_dts       AS risk_load_dts,
        hashdiff       AS risk_hashdiff
    FROM raw_vault.sat_customer_risk
    QUALIFY LEAD(load_dts) OVER (
        PARTITION BY customer_hk
        ORDER BY load_dts ASC
    ) IS NULL
)

SELECT
    -- Hub identity columns
    h.customer_hk,
    h.customer_id,
    h.load_dts                          AS hub_load_dts,
    h.record_source                     AS hub_record_source,

    -- Profile attributes (from SAT_CUSTOMER_PROFILE)
    p.first_name,
    p.last_name,
    p.email_address,
    p.phone_number,
    p.date_of_birth,
    p.nationality,
    p.profile_load_dts,

    -- KYC attributes (from SAT_CUSTOMER_KYC)
    k.kyc_status,
    k.kyc_tier,
    k.document_type,
    k.document_expiry,
    k.verified_by,
    k.approval_ts,
    k.kyc_load_dts,

    -- Risk attributes (from SAT_CUSTOMER_RISK)
    r.risk_score,
    r.risk_tier,
    r.model_version,
    r.scoring_ts,
    r.risk_load_dts,

    -- BUSINESS RULE 1: Composite customer status
    -- This is the first business rule applied in the Business Vault layer.
    -- It combines KYC status and risk tier into a single operational status.
    -- Raw Vault knows nothing of this logic — it only stores what arrived.
    CASE
        WHEN k.kyc_status = 'APPROVED' AND r.risk_tier = 'LOW'
            THEN 'ACTIVE_LOW_RISK'
        WHEN k.kyc_status = 'APPROVED' AND r.risk_tier = 'MEDIUM'
            THEN 'ACTIVE_MEDIUM_RISK'
        WHEN k.kyc_status = 'APPROVED' AND r.risk_tier = 'HIGH'
            THEN 'ACTIVE_HIGH_RISK'
        WHEN k.kyc_status = 'IN_REVIEW'
            THEN 'PENDING_KYC'
        WHEN k.kyc_status = 'REJECTED'
            THEN 'KYC_REJECTED'
        WHEN k.kyc_status IS NULL
            THEN 'AWAITING_KYC'
        ELSE 'UNKNOWN'
    END                                 AS customer_status,

    -- BUSINESS RULE 2: Product eligibility flag
    -- Derived from the combination of KYC approval and acceptable risk tier.
    -- Downstream marts consume this flag directly rather than replicating
    -- the CASE logic in every mart model.
    CASE
        WHEN k.kyc_status = 'APPROVED'
         AND r.risk_tier IN ('LOW', 'MEDIUM')
        THEN TRUE
        ELSE FALSE
    END                                 AS is_product_eligible

FROM raw_vault.hub_customer          h
LEFT JOIN profile_current            p ON h.customer_hk = p.customer_hk
LEFT JOIN kyc_current                k ON h.customer_hk = k.customer_hk
LEFT JOIN risk_current               r ON h.customer_hk = r.customer_hk;


-------------------------------------------------------------------------------
-- Part 4: Check the result
-------------------------------------------------------------------------------

SELECT first_name, email_address, kyc_status, risk_tier, customer_status, is_product_eligible
FROM business_vault.bv_customer_360
ORDER BY first_name;

-- Expected: one row per customer, with the latest version of each satellite
--
-- first_name | email_address             | kyc_status | risk_tier | customer_status    | is_product_eligible
-- Alice      | alice.m@example.com       | APPROVED   | LOW       | ACTIVE_LOW_RISK    | TRUE
-- Bruno      | bruno.keller@example.com  | APPROVED   | MEDIUM    | ACTIVE_MEDIUM_RISK | TRUE
-- Chloe      | chloe.janssen@example.com | APPROVED   | HIGH      | ACTIVE_HIGH_RISK   | FALSE
-- David      | david.rossi@example.com   | IN_REVIEW  | LOW       | PENDING_KYC        | FALSE
-- Emilia     | emilia.novak@example.com  | REJECTED   | HIGH      | KYC_REJECTED       | FALSE
-- Farid      | farid.haddad@example.com  | NULL       | NULL      | AWAITING_KYC       | FALSE
-- Greta      | greta.lind@example.com    | APPROVED   | NULL      | UNKNOWN            | FALSE

-- Clean up
-- DROP DATABASE practical_data_modeling_ch1;
-- DROP WAREHOUSE practical_data_modeling_wh;