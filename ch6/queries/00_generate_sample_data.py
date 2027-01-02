# Databricks notebook source
# MAGIC %md
# MAGIC ## Chapter 6: generate the sample data on Databricks
# MAGIC Run this notebook first, on Databricks Free Edition. Then run `03_table_history.py`, `05_transaction_versions.sql`, and `06_clustering_benchmark.sql`.
# MAGIC
# MAGIC It creates two tables, 1,000 times smaller than OmniFin's:
# MAGIC - `omnifin.raw_vault.sat_transaction_fintech`: 6.4 million rows, loaded from 2026-12-01 to 2026-12-31
# MAGIC - `omnifin.business_vault.customer_transaction`: rebuilt after every night, for the table history of Day 1
# MAGIC
# MAGIC **Warning:** it first drops these two tables if they exist.
# MAGIC
# MAGIC The transaction keys are the same at every run, so the lookups of the chapter find their row.
# MAGIC The other values are random, so your results can differ a little from the figures.
# MAGIC Each row is a different transaction: this data has no status changes.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS omnifin;
# MAGIC DROP TABLE IF EXISTS omnifin.business_vault.customer_transaction;
# MAGIC DROP TABLE IF EXISTS omnifin.raw_vault.sat_transaction_fintech;

# COMMAND ----------

from datetime import date, timedelta

CATALOG        = "omnifin"
INITIAL_ROWS   = 3_600_000      # ← fintech history migrated at go-live: adjust for your scale
NIGHTLY_ROWS_BEFORE =     4_700
NIGHTLY_ROWS_AFTER  =     5_700
BACKFILL_ROWS  =  2_644_000      # ← the last migration wave
NIGHTS         = 30              # the benchmark needs all 30 nights
BACKFILL_NIGHT = 16
RISK_SIGNALS        = 190
GO_LIVE        = date(2026, 12, 1)

for schema in ("raw_vault", "business_vault"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.raw_vault.sat_transaction_fintech (
  transaction_hk        BINARY        NOT NULL,
  load_dts              TIMESTAMP     NOT NULL,
  applied_dts           TIMESTAMP     NOT NULL,
  record_source         STRING        NOT NULL,
  hash_diff             BINARY        NOT NULL,
  transaction_status    STRING,
  value_date            DATE,
  transaction_amount    DECIMAL(18,4),
  transaction_currency  STRING,
  transaction_type      STRING,
  channel               STRING,
  payload               VARIANT       NOT NULL
)
CLUSTER BY (load_dts)
TBLPROPERTIES ('delta.appendOnly' = 'true')
""")

LOAD_SQL = """
INSERT INTO {catalog}.raw_vault.sat_transaction_fintech
WITH base AS (
    SELECT
        id + {id_offset} + 1                                  AS rn,

        -- ── Event timing ──
        CAST(floor(rand() * 1065) AS INT)                     AS date_offset,    -- history: days from 2024-01-01
        CAST(floor(rand() * 11) + 1 AS INT)                   AS date_weight,    -- nightly: SWIFT and correction lags
        CAST(floor(rand() * 86400) AS INT)                    AS time_of_day_s,
        CAST(floor(rand() * 5400) AS INT)                     AS arrival_s,      -- lands within 90 minutes of 01:00

        -- ── Customer: fintech customers only ──
        CAST(floor(rand() * 1600000) + 800001 AS INT)         AS cust_sk,

        -- ── Categorical dice rolls ──
        CAST(floor(rand() * 100) + 1 AS INT)                  AS type_roll,
        CAST(floor(rand() * 100) + 1 AS INT)                  AS status_roll,
        CAST(floor(rand() * 100) + 1 AS INT)                  AS ccy_roll,
        CAST(floor(rand() * 100) + 1 AS INT)                  AS channel_roll,

        -- ── Measures ──
        ROUND(EXP(2.3 + floor(rand() * 971) / 100.0), 2)      AS raw_amt,
        CAST(floor(rand() * 9000) + 1000 AS INT)              AS mcc_code,
        ROUND(0.50 + rand() * 0.49, 2)                        AS mcc_confidence
    FROM range({rows})
),
derived AS (
    SELECT *,
        {applied_date}                                        AS applied_date,
        concat('FTX', lpad(CAST(rn AS STRING), 12, '0'))      AS transaction_ref,
        CASE WHEN type_roll <= 45 THEN 'POS' WHEN type_roll <= 75 THEN 'PMT'
             WHEN type_roll <= 95 THEN 'TRF' ELSE 'ATM' END   AS txn_type,
        CASE WHEN status_roll <= 80 THEN 'AP' WHEN status_roll <= 90 THEN 'PE'
             WHEN status_roll <= 97 THEN 'RE' ELSE 'CA' END   AS txn_status,
        CASE WHEN ccy_roll <= 55 THEN 'EUR' WHEN ccy_roll <= 85 THEN 'GBP'
             WHEN ccy_roll <= 95 THEN 'USD' ELSE 'CHF' END    AS txn_ccy,
        CASE WHEN channel_roll <= 85 THEN 'MOBILE' ELSE 'WEB' END AS txn_channel
    FROM base
),
events AS (
    SELECT
        transaction_ref,
        timestampadd(SECOND, time_of_day_s, CAST(applied_date AS TIMESTAMP)) AS applied_dts,
        timestampadd(SECOND, arrival_s, TIMESTAMP'{load_date} 01:00:00')     AS load_dts,
        named_struct(
            'event_id',               uuid(),
            'schema_version',         '2.3.0',
            'producer',               'payments-service',
            'transaction_ref',        transaction_ref,
            'status_timestamp',       CAST(timestampadd(SECOND, time_of_day_s, CAST(applied_date AS TIMESTAMP)) AS STRING),
            'transaction_status',     txn_status,
            'value_date',             CAST(applied_date AS STRING),
            'amount',                 raw_amt,
            'currency',               txn_ccy,
            'transaction_type',       txn_type,
            'channel',                txn_channel,
            'user_uuid',              md5(CAST(cust_sk AS STRING)),
            'merchant_category_code', named_struct('code', mcc_code,
                                                   'confidence', mcc_confidence,
                                                   'source', 'ml_classifier'),
            'device_id',   md5(concat('device-', CAST(cust_sk AS STRING))),
            'device_os',   CASE cust_sk % 2 WHEN 0 THEN 'iOS' ELSE 'Android' END,
            'app_version', concat('5.', CAST(cust_sk % 20 AS STRING)),
            'ip_address', concat_ws('.', CAST(floor(rand() * 256) AS STRING), CAST(floor(rand() * 256) AS STRING),
                                         CAST(floor(rand() * 256) AS STRING), CAST(floor(rand() * 256) AS STRING)),
            'risk_signals', transform(sequence(1, {risk_signals}),
                                      x -> (hash(rn, x) & 2147483647) / 2147483647.0)
        ) AS p
    FROM derived
)
SELECT
    unhex(sha2(upper(trim(transaction_ref)), 256))             AS transaction_hk,
    load_dts,
    applied_dts,
    'KAFKA:PAYMENTS.TRANSACTION.POSTED'                        AS record_source,
    unhex(sha2(concat_ws('||', p.transaction_status, p.value_date, CAST(p.amount AS STRING),
                         p.currency, p.transaction_type, p.channel,
                         to_json(p.merchant_category_code)), 256)) AS hash_diff,
    p.transaction_status,
    CAST(p.value_date AS DATE),
    CAST(p.amount AS DECIMAL(18,4)),
    p.currency,
    p.transaction_type,
    p.channel,
    parse_json(to_json(p))                                     AS payload
FROM events
"""

BV_SQL = """
CREATE OR REPLACE TABLE {catalog}.business_vault.customer_transaction
CLUSTER BY (load_dts) AS
SELECT transaction_hk, load_dts, applied_dts, record_source,
       transaction_status, value_date, transaction_amount, transaction_currency,
       transaction_type, channel,
       try_variant_get(payload, '$.merchant_category_code.code', 'STRING') AS merchant_category_code,
       payload                                        -- kept "just in case"
FROM {catalog}.raw_vault.sat_transaction_fintech
"""

HISTORY_DATE = "date_add(DATE'2024-01-01', date_offset)"

def nightly_date(night):
    return (f"date_add(DATE'{night}', CASE date_weight WHEN 8 THEN -1 WHEN 9 THEN -2 "
            f"WHEN 10 THEN -3 WHEN 11 THEN 1 ELSE 0 END)")

def load(rows, id_offset, applied_date, load_date):
    spark.sql(LOAD_SQL.format(catalog=CATALOG, rows=rows, id_offset=id_offset,
                              applied_date=applied_date, load_date=load_date, risk_signals=RISK_SIGNALS))
    return id_offset + rows

next_id = load(INITIAL_ROWS, 0, HISTORY_DATE, GO_LIVE)
for n in range(1, NIGHTS + 1):
    night = GO_LIVE + timedelta(days=n)
    rows = NIGHTLY_ROWS_BEFORE if n < BACKFILL_NIGHT else NIGHTLY_ROWS_AFTER
    next_id = load(rows, next_id, nightly_date(night), night)
    if n == BACKFILL_NIGHT:
        next_id = load(BACKFILL_ROWS, next_id, HISTORY_DATE, night)
    spark.sql(BV_SQL.format(catalog=CATALOG))

# COMMAND ----------

# MAGIC %md
# MAGIC Expected result: 6,400,000 rows and 6,400,000 transactions, from 2026-12-01 to 2026-12-31, and 2 lookup keys found

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*)                       AS total_rows,
# MAGIC        count(DISTINCT transaction_hk) AS transactions,
# MAGIC        min(load_dts)                  AS first_load,
# MAGIC        max(load_dts)                  AS last_load,
# MAGIC        count_if(transaction_hk IN (
# MAGIC          unbase64('+zpOkAmDZrt8qLCnr83DqnZFsagpJJqR+lCz27keFfk='),
# MAGIC          unhex('9A2126CAB1724E392B08CA030A3DDB73C5356FA8D33D1456C664913D3F1C9300'))) AS lookup_keys_found
# MAGIC FROM omnifin.raw_vault.sat_transaction_fintech;
