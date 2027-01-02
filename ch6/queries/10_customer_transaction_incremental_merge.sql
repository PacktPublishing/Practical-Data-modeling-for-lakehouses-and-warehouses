-- The incremental load of customer_transaction. Dialect: Databricks SQL.
-- Order of a run: refresh the bridge (08_bridge_customer_account.sql), then parts 2 and 3 of this script
-- in the same session, because the variables only exist in the session that declares them.
-- Part 1 runs once, with the first full load.
-- It needs the Raw Vault and Business Vault tables of Chapters 2, 4, and 5, which the sample data doesn't create.
SET TIME ZONE 'UTC';

-------------------------------------------------------------------------------
-- Part 1, once: the build view, then a full load that gives every row its hash_diff
-------------------------------------------------------------------------------
CREATE OR REPLACE VIEW omnifin.business_vault.v_customer_transaction_build AS
WITH latest_fintech AS (
  SELECT *
  FROM omnifin.raw_vault.sat_transaction_fintech
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY transaction_hk ORDER BY applied_dts DESC, load_dts DESC) = 1
),
latest_status AS (
  SELECT *
  FROM omnifin.raw_vault.sat_transaction_fintech_status
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY transaction_hk ORDER BY applied_dts DESC, load_dts DESC) = 1
),
latest_omnifin AS (
  SELECT *
  FROM omnifin.raw_vault.sat_transaction_omnifin
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY transaction_hk ORDER BY applied_dts DESC, load_dts DESC) = 1
),
latest_fx AS (
  SELECT transaction_hk, transaction_amount_eur
  FROM omnifin.business_vault.sat_transaction_fx
  WHERE record_source = 'FX_CONVERSION_V1'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY transaction_hk ORDER BY applied_dts DESC, load_dts DESC) = 1
),
latest_zone AS (
  SELECT customer_hk, data_zone
  FROM omnifin.business_vault.sat_customer_data_zone
  WHERE record_source = 'DATA_ZONE_V1'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY customer_hk ORDER BY applied_dts DESC, load_dts DESC) = 1
),
payment_time AS (
  SELECT transaction_hk, min(applied_dts) AS transaction_timestamp
  FROM (
    SELECT transaction_hk, applied_dts FROM omnifin.raw_vault.sat_transaction_omnifin
    UNION ALL
    SELECT transaction_hk, applied_dts FROM omnifin.raw_vault.sat_transaction_fintech
  )
  GROUP BY transaction_hk
),
transaction_owner AS (
  SELECT lat.transaction_hk,
         lat.account_hk,
         p.transaction_timestamp,
         b.customer_hk,
         b.master_customer_hk
  FROM omnifin.raw_vault.link_account_transaction lat
  JOIN payment_time p
    ON p.transaction_hk = lat.transaction_hk
  LEFT JOIN omnifin.business_vault.bridge_customer_account b
    ON  b.account_hk  = lat.account_hk
    AND b.holder_role = 'PRIMARY'
    AND p.transaction_timestamp >= b.effective_from
    AND p.transaction_timestamp <  b.effective_to
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY lat.transaction_hk ORDER BY b.effective_from DESC, b.customer_hk) = 1
),
rating_at_transaction AS (
  SELECT o.transaction_hk,
         max_by(s.risk_rating, struct(s.applied_dts, s.load_dts)) AS risk_rating
  FROM transaction_owner o
  JOIN omnifin.raw_vault.sat_customer_omnifin s
    ON  s.customer_hk = o.master_customer_hk
    AND s.applied_dts < date_trunc('DAY', o.transaction_timestamp) + INTERVAL 24 HOURS
    AND s.load_dts    < date_trunc('DAY', o.transaction_timestamp) + INTERVAL 27 HOURS
  GROUP BY o.transaction_hk
),
assembled AS (
  SELECT
    h.transaction_hk,
    h.transaction_bk                                           AS transaction_id,
    o.account_hk,
    o.customer_hk,
    o.master_customer_hk,
    p.transaction_timestamp,
    coalesce(lo.transaction_type,     lf.transaction_type)     AS transaction_type,
    coalesce(lo.transaction_status, ls.transaction_status,
             lf.transaction_status)                            AS transaction_status,
    coalesce(lo.value_date,           lf.value_date)           AS value_date,
    coalesce(lo.transaction_amount,   lf.transaction_amount)   AS transaction_amount,
    coalesce(lo.transaction_currency, lf.transaction_currency) AS transaction_currency,
    fx.transaction_amount_eur,
    coalesce(lo.channel,              lf.channel)              AS channel,
    z.data_zone,
    r.risk_rating                                              AS risk_rating_at_transaction,
    -- the payload fields promoted on Day 1 go here, and into the hash_diff
    CASE WHEN o.account_hk IS NULL THEN 0 ELSE 1 END           AS record_valid_flag,
    coalesce(lo.record_source, lf.record_source)               AS record_source,
    coalesce(lo.load_dts, greatest(lf.load_dts, ls.load_dts))  AS load_dts,
    coalesce(lo.applied_dts,
             greatest(lf.applied_dts, ls.applied_dts))         AS applied_dts
  FROM omnifin.raw_vault.hub_transaction h
  LEFT JOIN latest_omnifin        lo ON lo.transaction_hk = h.transaction_hk
  LEFT JOIN latest_fintech        lf ON lf.transaction_hk = h.transaction_hk
  LEFT JOIN latest_status         ls ON ls.transaction_hk = h.transaction_hk
  LEFT JOIN latest_fx             fx ON fx.transaction_hk = h.transaction_hk
  LEFT JOIN payment_time          p  ON p.transaction_hk  = h.transaction_hk
  LEFT JOIN transaction_owner     o  ON o.transaction_hk  = h.transaction_hk
  LEFT JOIN rating_at_transaction r  ON r.transaction_hk  = h.transaction_hk
  LEFT JOIN latest_zone           z  ON z.customer_hk     = o.customer_hk
)
SELECT *,
       unhex(sha2(concat_ws('||',
         coalesce(hex(account_hk),                        '^^'),
         coalesce(hex(customer_hk),                       '^^'),
         coalesce(hex(master_customer_hk),                '^^'),
         coalesce(cast(transaction_timestamp AS STRING),  '^^'),
         coalesce(transaction_type,                       '^^'),
         coalesce(transaction_status,                     '^^'),
         coalesce(cast(value_date AS STRING),             '^^'),
         coalesce(cast(transaction_amount AS STRING),     '^^'),
         coalesce(transaction_currency,                   '^^'),
         coalesce(cast(transaction_amount_eur AS STRING), '^^'),
         coalesce(channel,                                '^^'),
         coalesce(data_zone,                              '^^'),
         coalesce(risk_rating_at_transaction,             '^^'),
         coalesce(cast(record_valid_flag AS STRING),      '^^')
       ), 256)) AS hash_diff
FROM assembled;

CREATE OR REPLACE TABLE omnifin.business_vault.customer_transaction
CLUSTER BY (load_dts)
TBLPROPERTIES (
  'delta.universalFormat.enabledFormats' = 'iceberg',
  'delta.enableIcebergCompatV3'          = 'true'
)
AS
SELECT *, current_timestamp() AS _bv_loaded_at
FROM omnifin.business_vault.v_customer_transaction_build;

-------------------------------------------------------------------------------
-- Part 2, every run: the two variables
-------------------------------------------------------------------------------
-- Taken once, before anything is read
DECLARE OR REPLACE VARIABLE run_started TIMESTAMP DEFAULT current_timestamp();

-- The newest stamp already in the table, minus the overlap
DECLARE OR REPLACE VARIABLE changes_since TIMESTAMP;
SET VAR changes_since = (
  SELECT coalesce(max(_bv_loaded_at), TIMESTAMP '1900-01-01') - INTERVAL 1 HOUR
  FROM omnifin.business_vault.customer_transaction
);

-------------------------------------------------------------------------------
-- Part 3, every run: the merge
-------------------------------------------------------------------------------
MERGE INTO omnifin.business_vault.customer_transaction AS t
USING (
  SELECT b.*,
         run_started AS _bv_loaded_at
  FROM omnifin.business_vault.v_customer_transaction_build b
  WHERE b.transaction_hk IN (
    SELECT transaction_hk FROM omnifin.raw_vault.hub_transaction
     WHERE load_dts > changes_since
    UNION
    SELECT transaction_hk FROM omnifin.raw_vault.sat_transaction_omnifin
     WHERE load_dts > changes_since
    UNION
    SELECT transaction_hk FROM omnifin.raw_vault.sat_transaction_fintech
     WHERE load_dts > changes_since
    UNION
    SELECT transaction_hk FROM omnifin.raw_vault.sat_transaction_fintech_status
     WHERE load_dts > changes_since
    UNION
    SELECT transaction_hk FROM omnifin.business_vault.sat_transaction_fx
     WHERE load_dts > changes_since
    UNION
    SELECT transaction_hk FROM omnifin.raw_vault.link_account_transaction
     WHERE load_dts > changes_since
    UNION
    -- a new data zone reaches every transaction of the customer's accounts
    SELECT lat.transaction_hk
    FROM omnifin.business_vault.sat_customer_data_zone z
    JOIN omnifin.raw_vault.link_customer_account lca    ON lca.customer_hk = z.customer_hk
    JOIN omnifin.raw_vault.link_account_transaction lat ON lat.account_hk  = lca.account_hk
    WHERE z.load_dts > changes_since
    UNION
    -- a new or revoked identity match reaches the duplicate's transactions
    SELECT lat.transaction_hk
    FROM omnifin.business_vault.sat_sal_customer_match m
    JOIN omnifin.business_vault.sal_customer sal        ON sal.sal_customer_hk = m.sal_customer_hk
    JOIN omnifin.raw_vault.link_customer_account lca    ON lca.customer_hk = sal.duplicate_customer_hk
    JOIN omnifin.raw_vault.link_account_transaction lat ON lat.account_hk  = lca.account_hk
    WHERE m.load_dts > changes_since
    UNION
    -- a new or corrected account holder reaches every transaction of the account
    SELECT lat.transaction_hk
    FROM omnifin.raw_vault.sat_customer_account_omnifin r
    JOIN omnifin.raw_vault.link_account_transaction lat ON lat.account_hk  = r.account_hk
    WHERE r.load_dts > changes_since
    UNION
    SELECT lat.transaction_hk
    FROM omnifin.raw_vault.sat_customer_account_fintech r
    JOIN omnifin.raw_vault.link_account_transaction lat ON lat.account_hk  = r.account_hk
    WHERE r.load_dts > changes_since
  )
) AS s
ON t.transaction_hk = s.transaction_hk
WHEN MATCHED AND t.hash_diff <> s.hash_diff THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
