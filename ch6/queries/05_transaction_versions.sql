-- Day 4: how many versions each transaction has, and what changed between two versions. Dialect: Databricks SQL.
-- Run it after 00_generate_sample_data.py.
-- The sample data has one version per transaction, so the first query returns one row, and the second one returns NULL.
SELECT versions, count(*) AS transactions
FROM (
  SELECT transaction_hk, count(*) AS versions
  FROM omnifin.raw_vault.sat_transaction_fintech
  WHERE load_dts >= TIMESTAMP '2026-11-01'
  GROUP BY transaction_hk
)
GROUP BY versions
ORDER BY versions;

SELECT round(count_if(transaction_status <> prev_status) / count(*), 3)
       AS status_changed_share
FROM (
  SELECT transaction_status,
         lag(transaction_status) OVER (
           PARTITION BY transaction_hk ORDER BY applied_dts, load_dts) AS prev_status
  FROM omnifin.raw_vault.sat_transaction_fintech
  WHERE load_dts >= TIMESTAMP'2026-11-01'
)
WHERE prev_status IS NOT NULL;

-- The new satellite for the status
CREATE TABLE IF NOT EXISTS omnifin.raw_vault.sat_transaction_fintech_status (
  transaction_hk        BINARY NOT NULL,
  load_dts              TIMESTAMP NOT NULL,
  applied_dts           TIMESTAMP NOT NULL,
  record_source         STRING NOT NULL,
  hash_diff             BINARY NOT NULL,
  transaction_status    STRING
)
CLUSTER BY (load_dts)
TBLPROPERTIES ('delta.appendOnly' = 'true');
