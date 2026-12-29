-- hub_customer: one idempotent load for the business keys of both banks
-- Expected result: 4 rows. A second run inserts nothing.
USE CATALOG practical_data_modeling_ch2;

MERGE INTO raw_vault.hub_customer AS target
USING (
  SELECT
    SHA2(UPPER(TRIM(source_key)), 256) AS customer_hk,
    MIN(TRIM(source_key)) AS customer_bk,
    MIN(load_dts) AS load_dts,
    MIN(record_source) AS record_source
  FROM (
    SELECT customer_id AS source_key, load_dts,
           'CORE_BANKING_SYSTEM' AS record_source
    FROM staging.stg_customer_omnifin
    UNION ALL
    SELECT user_uuid, load_dts, 'KAFKA:CUSTOMER.PROFILE.CHANGED'
    FROM staging.stg_kafka_customer_profile_changed
  )
  WHERE source_key IS NOT NULL
  GROUP BY SHA2(UPPER(TRIM(source_key)), 256)
) AS source
ON target.customer_hk = source.customer_hk
WHEN NOT MATCHED THEN INSERT *;
