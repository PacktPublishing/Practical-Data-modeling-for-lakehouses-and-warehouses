-- Checks for the declared grains and the time rules. Every row must return PASS.
USE CATALOG practical_data_modeling_ch2;
SET TIME ZONE 'UTC';

WITH pit AS (
  SELECT h.customer_bk, p.snapshot_date, so.risk_rating, so.customer_segment, sf.preferred_channel, sf.risk_score
  FROM business_vault.pit_customer p
  JOIN raw_vault.hub_customer h ON h.customer_hk = p.master_customer_hk
  LEFT JOIN raw_vault.sat_customer_omnifin so
    ON so.customer_hk = p.sat_customer_omnifin_hk AND so.applied_dts = p.sat_customer_omnifin_adts AND so.load_dts = p.sat_customer_omnifin_ldts
  LEFT JOIN raw_vault.sat_customer_fintech sf
    ON sf.customer_hk = p.sat_customer_fintech_hk AND sf.applied_dts = p.sat_customer_fintech_adts AND sf.load_dts = p.sat_customer_fintech_ldts
  WHERE h.customer_bk = 'CUS-00461'
),
-- One base row, then one row per payload column with only that column changed
profile AS (
  SELECT * FROM VALUES
    ('base',              'A', 'a@x', '+1', 'PLUS', 'VERIFIED', CAST(1.00 AS DECIMAL(5,2)), 'APP'),
    ('full_name',         'B', 'a@x', '+1', 'PLUS', 'VERIFIED', CAST(1.00 AS DECIMAL(5,2)), 'APP'),
    ('email_address',     'A', 'b@x', '+1', 'PLUS', 'VERIFIED', CAST(1.00 AS DECIMAL(5,2)), 'APP'),
    ('mobile_number',     'A', 'a@x', '+2', 'PLUS', 'VERIFIED', CAST(1.00 AS DECIMAL(5,2)), 'APP'),
    ('customer_tier',     'A', 'a@x', '+1', 'FREE', 'VERIFIED', CAST(1.00 AS DECIMAL(5,2)), 'APP'),
    ('kyc_status',        'A', 'a@x', '+1', 'PLUS', NULL,       CAST(1.00 AS DECIMAL(5,2)), 'APP'),
    ('risk_score',        'A', 'a@x', '+1', 'PLUS', 'VERIFIED', CAST(2.00 AS DECIMAL(5,2)), 'APP'),
    ('preferred_channel', 'A', 'a@x', '+1', 'PLUS', 'VERIFIED', CAST(1.00 AS DECIMAL(5,2)), 'EMAIL')
    AS t(changed_column, full_name, email_address, mobile_number, customer_tier, kyc_status, risk_score, preferred_channel)
),
-- Every matching decision loaded twice, then the same rules as the customer_identity view
replayed_decision AS (
  SELECT *
  FROM (SELECT * FROM business_vault.xref_customer UNION ALL SELECT * FROM business_vault.xref_customer)
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY source_customer_hk, master_customer_hk
    ORDER BY match_priority, load_dts DESC, match_status DESC) = 1
),
replayed_match AS (
  SELECT *
  FROM replayed_decision
  WHERE match_status = 'MATCHED'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY source_customer_hk
    ORDER BY match_priority, load_dts DESC, master_customer_hk) = 1
),
checks AS (
  SELECT 1 AS check_id, 'hub_customer: one row per hash key' AS check_name,
         COUNT(*) = COUNT(DISTINCT customer_hk) AND COUNT(*) = 4 AS passed FROM raw_vault.hub_customer
  UNION ALL
  SELECT 2, 'sat_customer_omnifin: a value that comes back is kept (LOW, HIGH, LOW)',
         COUNT_IF(s.risk_rating = 'LOW' AND s.applied_dts = TIMESTAMP '2026-06-14 11:00:00') = 1
  FROM raw_vault.sat_customer_omnifin s
  UNION ALL
  SELECT 3, 'hash_diff: each payload column changes it on its own',
         COUNT(DISTINCT SHA2(CONCAT_WS('||',
           COALESCE(UPPER(TRIM(full_name)), '^^'), COALESCE(UPPER(TRIM(email_address)), '^^'),
           COALESCE(UPPER(TRIM(mobile_number)), '^^'), COALESCE(UPPER(TRIM(customer_tier)), '^^'),
           COALESCE(UPPER(TRIM(kyc_status)), '^^'), COALESCE(CAST(risk_score AS STRING), '^^'),
           COALESCE(UPPER(TRIM(preferred_channel)), '^^')), 256)) = 8
         -- and the formula tested here is the one that loaded the satellite
         AND (SELECT COUNT(*) FROM raw_vault.sat_customer_fintech
              WHERE hash_diff <> SHA2(CONCAT_WS('||',
                COALESCE(UPPER(TRIM(full_name)), '^^'), COALESCE(UPPER(TRIM(email_address)), '^^'),
                COALESCE(UPPER(TRIM(mobile_number)), '^^'), COALESCE(UPPER(TRIM(customer_tier)), '^^'),
                COALESCE(UPPER(TRIM(kyc_status)), '^^'), COALESCE(CAST(risk_score AS STRING), '^^'),
                COALESCE(UPPER(TRIM(preferred_channel)), '^^')), 256)) = 0
  FROM profile
  UNION ALL
  SELECT 4, 'customer_identity: one master per source key, and every hub key is covered',
         COUNT(*) = COUNT(DISTINCT customer_hk) AND COUNT(*) = (SELECT COUNT(*) FROM raw_vault.hub_customer)
  FROM business_vault.customer_identity
  UNION ALL
  SELECT 5, 'xref_customer: both keys of every match exist in the hub',
         COUNT_IF(s.customer_hk IS NULL OR m.customer_hk IS NULL) = 0
  FROM business_vault.xref_customer x
  LEFT JOIN raw_vault.hub_customer s ON s.customer_hk = x.source_customer_hk
  LEFT JOIN raw_vault.hub_customer m ON m.customer_hk = x.master_customer_hk
  UNION ALL
  SELECT 6, 'customer_identity: a master is its own master',
         COUNT_IF(m.master_customer_hk <> m.customer_hk) = 0
  FROM business_vault.customer_identity i
  JOIN business_vault.customer_identity m ON m.customer_hk = i.master_customer_hk
  UNION ALL
  SELECT 7, 'pit_customer: one row per customer and day',
         COUNT(*) = COUNT(DISTINCT master_customer_hk, snapshot_date) FROM business_vault.pit_customer
  UNION ALL
  SELECT 8, 'pit_customer: the last of two changes on the same day wins',
         COUNT_IF(snapshot_date = DATE '2026-06-08' AND preferred_channel = 'EMAIL') = 1 FROM pit
  UNION ALL
  SELECT 9, 'pit_customer: an out-of-order event does not replace a newer one',
         COUNT_IF(snapshot_date = DATE '2026-06-09' AND risk_score = 12.50) = 1 FROM pit
  UNION ALL
  SELECT 10, 'pit_customer: a row loaded after the close does not change the snapshot',
         COUNT_IF(snapshot_date = DATE '2026-06-17' AND customer_segment = 'RETAIL') = 1
         AND COUNT_IF(snapshot_date = DATE '2026-06-19' AND customer_segment = 'PREMIUM') = 1 FROM pit
  UNION ALL
  SELECT 11, 'bridge_customer_account: periods of the same pair never overlap',
         COUNT(*) = 0
  FROM business_vault.bridge_customer_account a
  JOIN business_vault.bridge_customer_account b
    ON a.master_customer_hk = b.master_customer_hk AND a.account_hk = b.account_hk
    AND a.effective_from < b.effective_from AND b.effective_from < a.effective_to
  UNION ALL
  SELECT 12, 'bridge_customer_account: one primary holder at a time',
         COUNT(*) = 0
  FROM business_vault.bridge_customer_account a
  JOIN business_vault.bridge_customer_account b
    ON a.account_hk = b.account_hk AND a.holder_role = 'PRIMARY' AND b.holder_role = 'PRIMARY'
    AND a.master_customer_hk <> b.master_customer_hk
    AND a.effective_from < b.effective_to AND b.effective_from < a.effective_to
  UNION ALL
  SELECT 13, 'customer_transaction: one row per transaction, and no transaction is lost',
         COUNT(*) = COUNT(DISTINCT transaction_id) AND COUNT(*) = (SELECT COUNT(*) FROM raw_vault.hub_transaction)
         AND SUM(transaction_amount) = 450
  FROM business_vault.customer_transaction
  UNION ALL
  SELECT 14, 'customer_transaction: every customer and every account exists',
         COUNT_IF(c.master_customer_hk IS NULL OR a.account_hk IS NULL) = 0
  FROM business_vault.customer_transaction t
  LEFT JOIN business_vault.customer_current c ON c.master_customer_hk = t.master_customer_hk
  LEFT JOIN raw_vault.hub_account a ON a.account_hk = t.account_hk
  UNION ALL
  SELECT 15, 'customer_transaction: customer and risk rating are those of the time of the transaction',
         COUNT_IF(t.transaction_id IN ('TXN-1', 'TXN-2', 'TXN-3') AND h.customer_bk = 'CUS-00461'
                  AND t.risk_rating_at_transaction = 'HIGH') = 3
         AND COUNT_IF(t.transaction_id = 'TXN-4' AND h.customer_bk = 'CUS-00502'
                      AND t.risk_rating_at_transaction = 'MEDIUM') = 1
  FROM business_vault.customer_transaction t
  JOIN raw_vault.hub_customer h ON h.customer_hk = t.master_customer_hk
  UNION ALL
  SELECT 16, 'customer_identity: a rejected match wins a tie, and does not block the good one',
         COUNT(*) = 1
  FROM business_vault.customer_identity i
  JOIN raw_vault.hub_customer m ON m.customer_hk = i.master_customer_hk
  WHERE i.customer_hk = SHA2(UPPER('32cd1a7c-b8fd-462e-8f27-d6278264c761'), 256) AND m.customer_bk = 'CUS-00461'
  UNION ALL
  SELECT 17, 'satellites: running the loads again adds nothing',
         (SELECT COUNT(*) = 5 AND COUNT(DISTINCT customer_hk, applied_dts, hash_diff) = 5 FROM raw_vault.sat_customer_omnifin)
         AND (SELECT COUNT(*) = 5 AND COUNT(DISTINCT customer_hk, applied_dts, hash_diff) = 5 FROM raw_vault.sat_customer_fintech)
  UNION ALL
  SELECT 18, 'customer_current: one row per customer, and CUS-00461 has both sources',
         COUNT(*) = COUNT(DISTINCT master_customer_hk)
         AND COUNT(*) = (SELECT COUNT(DISTINCT master_customer_hk) FROM business_vault.customer_identity)
         AND COUNT_IF(customer_id = 'CUS-00461' AND has_omnifin_record AND has_fintech_record) = 1
  FROM business_vault.customer_current
  UNION ALL
  SELECT 19, 'customer_identity_history: intervals never overlap, and the open one is the current master',
         (SELECT COUNT(*) FROM business_vault.customer_identity_history a
          JOIN business_vault.customer_identity_history b
            ON a.customer_hk = b.customer_hk
            AND (a.effective_from <> b.effective_from OR a.master_customer_hk <> b.master_customer_hk)
            AND a.effective_from < b.effective_to AND b.effective_from < a.effective_to) = 0
         AND (SELECT COUNT(*) FROM business_vault.customer_identity_history c
              JOIN business_vault.customer_identity i ON i.customer_hk = c.customer_hk
              WHERE c.effective_to = TIMESTAMP '9999-12-31 23:59:59'
                AND c.master_customer_hk <> i.master_customer_hk) = 0
         -- the master changed when the identity document arrived on June 3
         AND COUNT_IF(m.customer_bk = 'CUS-00502' AND h.effective_from = TIMESTAMP '2026-06-02 03:00:00'
                      AND h.effective_to = TIMESTAMP '2026-06-03 03:00:00') = 1
         AND COUNT_IF(m.customer_bk = 'CUS-00461' AND h.effective_to = TIMESTAMP '9999-12-31 23:59:59') = 1
  FROM business_vault.customer_identity_history h
  JOIN raw_vault.hub_customer m ON m.customer_hk = h.master_customer_hk
  UNION ALL
  SELECT 20, 'customer_identity: loading every decision twice gives the same masters',
         COUNT(*) = (SELECT COUNT(DISTINCT source_customer_hk) FROM business_vault.xref_customer)
         AND COUNT_IF(r.master_customer_hk <> i.master_customer_hk) = 0
  FROM replayed_match r
  JOIN business_vault.customer_identity i ON i.customer_hk = r.source_customer_hk
  UNION ALL
  SELECT 21, 'customer_identity: a master leads back to its ID in each source',
         COUNT_IF(h.customer_bk = 'CUS-00461' AND so.customer_hk IS NOT NULL) = 1
         AND COUNT_IF(h.customer_bk = '32cd1a7c-b8fd-462e-8f27-d6278264c761' AND sf.customer_hk IS NOT NULL) = 1
         AND COUNT(*) = 2
  FROM business_vault.customer_identity i
  JOIN raw_vault.hub_customer h ON h.customer_hk = i.customer_hk
  LEFT JOIN (SELECT DISTINCT customer_hk FROM raw_vault.sat_customer_omnifin) so ON so.customer_hk = h.customer_hk
  LEFT JOIN (SELECT DISTINCT customer_hk FROM raw_vault.sat_customer_fintech) sf ON sf.customer_hk = h.customer_hk
  WHERE i.master_customer_hk = SHA2('CUS-00461', 256)
)
SELECT check_id, check_name, CASE WHEN passed THEN 'PASS' ELSE 'FAIL' END AS result
FROM checks
ORDER BY check_id;

-- The rows that Snowflake reads, with the current rating of each customer
SELECT t.transaction_id, t.transaction_timestamp, c.customer_id, a.account_bk AS account_id, t.transaction_amount,
       t.risk_rating_at_transaction, c.regulatory_risk_rating AS risk_rating_today, t.load_dts
FROM business_vault.customer_transaction t
JOIN business_vault.customer_current c ON c.master_customer_hk = t.master_customer_hk
JOIN raw_vault.hub_account a ON a.account_hk = t.account_hk
ORDER BY t.transaction_id;
