-- The identity crosswalk: which source keys belong to the same customer
-- Expected result: customer_identity has 4 rows (one per hub key) and 3 distinct masters.
USE CATALOG practical_data_modeling_ch2;

CREATE OR REPLACE TABLE business_vault.xref_customer (
  source_customer_hk  STRING    NOT NULL,
  master_customer_hk  STRING    NOT NULL,
  match_rule          STRING    NOT NULL,
  match_priority      INT       NOT NULL,
  match_status        STRING    NOT NULL,
  load_dts            TIMESTAMP NOT NULL
);

CREATE OR REPLACE VIEW business_vault.customer_identity AS
WITH current_decision AS (
  SELECT *
  FROM business_vault.xref_customer
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY source_customer_hk, master_customer_hk
    ORDER BY match_priority, load_dts DESC, match_status DESC) = 1
),
best_match AS (
  SELECT *
  FROM current_decision
  WHERE match_status = 'MATCHED'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY source_customer_hk
    ORDER BY match_priority, load_dts DESC, master_customer_hk) = 1
)
SELECT
  h.customer_hk,
  COALESCE(m.master_customer_hk, h.customer_hk) AS master_customer_hk
FROM raw_vault.hub_customer h
LEFT JOIN best_match m
  ON h.customer_hk = m.source_customer_hk;

-- The effective intervals: which master each source key had, and between which times.
-- For every decision time, the view applies the rules of customer_identity to what was known then.
CREATE OR REPLACE VIEW business_vault.customer_identity_history AS
WITH moments AS (
  SELECT source_customer_hk, effective_from,
    COALESCE(
      LEAD(effective_from) OVER (PARTITION BY source_customer_hk ORDER BY effective_from),
      TIMESTAMP '9999-12-31 23:59:59') AS effective_to
  FROM (SELECT DISTINCT source_customer_hk, load_dts AS effective_from FROM business_vault.xref_customer)
),
known_decision AS (
  SELECT m.source_customer_hk, m.effective_from,
         x.master_customer_hk, x.match_priority, x.match_status, x.load_dts
  FROM moments m
  JOIN business_vault.xref_customer x
    ON x.source_customer_hk = m.source_customer_hk
    AND x.load_dts <= m.effective_from
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY m.source_customer_hk, m.effective_from, x.master_customer_hk
    ORDER BY x.match_priority, x.load_dts DESC, x.match_status DESC) = 1
),
best_match AS (
  SELECT *
  FROM known_decision
  WHERE match_status = 'MATCHED'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY source_customer_hk, effective_from
    ORDER BY match_priority, load_dts DESC, master_customer_hk) = 1
)
SELECT
  m.source_customer_hk AS customer_hk,
  COALESCE(b.master_customer_hk, m.source_customer_hk) AS master_customer_hk,
  m.effective_from,
  m.effective_to
FROM moments m
LEFT JOIN best_match b
  ON b.source_customer_hk = m.source_customer_hk
  AND b.effective_from = m.effective_from;

-- Sample decisions. The algorithm first links the fintech key to CUS-00502, who has the same surname.
-- A day later, an identity document links it to CUS-00461. Then two manual reviews of the first match
-- disagree at the same time: the rejection wins, and the identity document still stands.
-- Running this statement again adds nothing.
MERGE INTO business_vault.xref_customer AS target
USING (
  SELECT SHA2(UPPER(source_bk), 256) AS source_customer_hk, SHA2(UPPER(master_bk), 256) AS master_customer_hk,
         match_rule, match_priority, match_status, load_dts
  FROM VALUES
    ('32cd1a7c-b8fd-462e-8f27-d6278264c761', 'CUS-00502', 'MATCHING_ALGORITHM', 3, 'MATCHED', TIMESTAMP '2026-06-02 03:00:00'),
    ('32cd1a7c-b8fd-462e-8f27-d6278264c761', 'CUS-00461', 'IDENTITY_DOCUMENT',  2, 'MATCHED', TIMESTAMP '2026-06-03 03:00:00'),
    ('32cd1a7c-b8fd-462e-8f27-d6278264c761', 'CUS-00502', 'MANUAL_REVIEW',      1, 'MATCHED', TIMESTAMP '2026-06-04 03:00:00'),
    ('32cd1a7c-b8fd-462e-8f27-d6278264c761', 'CUS-00502', 'MANUAL_REVIEW',      1, 'REVOKED', TIMESTAMP '2026-06-04 03:00:00')
    AS t(source_bk, master_bk, match_rule, match_priority, match_status, load_dts)
) AS source
ON  target.source_customer_hk = source.source_customer_hk
AND target.master_customer_hk = source.master_customer_hk
AND target.match_rule = source.match_rule
AND target.match_status = source.match_status
AND target.load_dts = source.load_dts
WHEN NOT MATCHED THEN INSERT *;
