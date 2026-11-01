CREATE OR REFRESH STREAMING TABLE omnifin.landing.core_banking_customer_raw (
  CONSTRAINT valid_record_length
    EXPECT (length(value) = 350) ON VIOLATION FAIL UPDATE,
  CONSTRAINT registered_layout_version
    EXPECT (record_type <> 'H' OR substr(value, 2, 8) = 'CUSTV007')
    ON VIOLATION FAIL UPDATE
)
AS SELECT
  value,
  substr(value, 1, 1) AS record_type,
  _metadata.file_path AS source_file,
  current_timestamp() AS _landing_ts
FROM STREAM read_files(
  '/Volumes/omnifin/landing/core_banking/customer/',
  format => 'text');