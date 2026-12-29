-- sat_customer_fintech: idempotent satellite load from the Kafka events
-- Expected result: 5 rows. A second run inserts nothing.
USE CATALOG practical_data_modeling_ch2;

MERGE INTO raw_vault.sat_customer_fintech AS target
USING (
  WITH hashed AS (
    SELECT
      SHA2(UPPER(TRIM(user_uuid)), 256) AS customer_hk,
      event_timestamp AS applied_dts,
      load_dts,
      'KAFKA:CUSTOMER.PROFILE.CHANGED' AS record_source,
      SHA2(CONCAT_WS('||',
        COALESCE(UPPER(TRIM(full_name)), '^^'),
        COALESCE(UPPER(TRIM(email_address)), '^^'),
        COALESCE(UPPER(TRIM(mobile_number)), '^^'),
        COALESCE(UPPER(TRIM(customer_tier)), '^^'),
        COALESCE(UPPER(TRIM(kyc_status)), '^^'),
        COALESCE(CAST(risk_score AS STRING), '^^'),
        COALESCE(UPPER(TRIM(preferred_channel)), '^^')), 256) AS hash_diff,
      full_name, email_address, mobile_number, customer_tier,
      kyc_status, risk_score, preferred_channel
    FROM staging.stg_kafka_customer_profile_changed
    WHERE user_uuid IS NOT NULL
  )
  SELECT *
  FROM hashed
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY customer_hk, applied_dts, hash_diff
    ORDER BY load_dts) = 1
) AS source
ON  target.customer_hk = source.customer_hk
AND target.applied_dts = source.applied_dts
AND target.hash_diff = source.hash_diff
WHEN NOT MATCHED THEN INSERT *;
