-- pit_customer: one row per master customer and per closed day
-- Expected result: 2 rows for Decemeber 1 and December 2, 2026, then 3 rows per day up to the last closed day.
USE CATALOG practical_data_modeling_ch2;
SET TIME ZONE 'UTC';

CREATE OR REPLACE TABLE business_vault.pit_customer AS
WITH snapshots AS (
  SELECT
    snapshot_date,
    CAST(DATE_ADD(snapshot_date, 1) AS TIMESTAMP) AS day_end,
    CAST(DATE_ADD(snapshot_date, 1) AS TIMESTAMP)
      + INTERVAL 3 HOURS AS closed_at
  FROM (
    SELECT EXPLODE(SEQUENCE(
      DATE '2026-06-01',
      DATE_SUB(CAST(CURRENT_TIMESTAMP() - INTERVAL 3 HOURS AS DATE), 1),
      INTERVAL 1 DAY)) AS snapshot_date
  )
),
customers AS (
  SELECT i.master_customer_hk, MIN(h.load_dts) AS first_load_dts
  FROM raw_vault.hub_customer h
  JOIN business_vault.customer_identity i
    ON h.customer_hk = i.customer_hk
  GROUP BY i.master_customer_hk
),
omnifin AS (
  SELECT i.master_customer_hk, s.snapshot_date,
    MAX_BY(STRUCT(o.customer_hk, o.applied_dts, o.load_dts),
           STRUCT(o.applied_dts, o.load_dts)) AS version
  FROM snapshots s
  JOIN raw_vault.sat_customer_omnifin o
    ON o.applied_dts < s.day_end AND o.load_dts < s.closed_at
  JOIN business_vault.customer_identity i
    ON o.customer_hk = i.customer_hk
  GROUP BY i.master_customer_hk, s.snapshot_date
),
fintech AS (
  SELECT i.master_customer_hk, s.snapshot_date,
    MAX_BY(STRUCT(f.customer_hk, f.applied_dts, f.load_dts),
           STRUCT(f.applied_dts, f.load_dts)) AS version
  FROM snapshots s
  JOIN raw_vault.sat_customer_fintech f
    ON f.applied_dts < s.day_end AND f.load_dts < s.closed_at
  JOIN business_vault.customer_identity i
    ON f.customer_hk = i.customer_hk
  GROUP BY i.master_customer_hk, s.snapshot_date
)
SELECT
  c.master_customer_hk,
  s.snapshot_date,
  o.version.customer_hk AS sat_customer_omnifin_hk,
  o.version.applied_dts AS sat_customer_omnifin_adts,
  o.version.load_dts AS sat_customer_omnifin_ldts,
  f.version.customer_hk AS sat_customer_fintech_hk,
  f.version.applied_dts AS sat_customer_fintech_adts,
  f.version.load_dts AS sat_customer_fintech_ldts
FROM snapshots s
JOIN customers c
  ON c.first_load_dts < s.closed_at
LEFT JOIN omnifin o
  ON o.master_customer_hk = c.master_customer_hk
  AND o.snapshot_date = s.snapshot_date
LEFT JOIN fintech f
  ON f.master_customer_hk = c.master_customer_hk
  AND f.snapshot_date = s.snapshot_date;
