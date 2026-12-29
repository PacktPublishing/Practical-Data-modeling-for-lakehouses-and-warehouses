-- sat_customer_omnifin: idempotent satellite load from the core banking batch
-- Expected result: 5 rows. A second run inserts nothing.
USE CATALOG practical_data_modeling_ch2;

MERGE INTO raw_vault.sat_customer_omnifin AS target
USING (
  WITH hashed AS (
    SELECT
      SHA2(UPPER(TRIM(customer_id)), 256) AS customer_hk,
      last_updated_at AS applied_dts,
      load_dts,
      'CORE_BANKING_SYSTEM' AS record_source,
      SHA2(CONCAT_WS('||',
        COALESCE(UPPER(TRIM(full_name)), '^^'),
        COALESCE(UPPER(TRIM(email)), '^^'),
        COALESCE(UPPER(TRIM(customer_segment)), '^^'),
        COALESCE(CAST(credit_limit AS STRING), '^^'),
        COALESCE(CAST(date_of_birth AS STRING), '^^'),
        COALESCE(UPPER(TRIM(risk_rating)), '^^')), 256) AS hash_diff,
      full_name, email, customer_segment,
      credit_limit, date_of_birth, risk_rating
    FROM staging.stg_customer_omnifin
    WHERE customer_id IS NOT NULL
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
