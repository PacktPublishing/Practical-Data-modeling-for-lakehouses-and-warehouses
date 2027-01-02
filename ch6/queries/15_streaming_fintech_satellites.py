# Databricks notebook source
# One stream that loads the two fintech transaction satellites from the landing table.
# Run it in a Databricks notebook or job, after 05_transaction_versions.sql, which creates the status satellite.
# It needs the landing table of Chapter 4, omnifin.landing.kafka_transaction.
# Serverless compute, such as Databricks Free Edition, doesn't accept this trigger:
# replace .trigger(processingTime="1 minute") with .trigger(availableNow=True).
from datetime import datetime, timezone
from pyspark.sql import Window, functions as F

# The staging view of Chapter 4 (ch4/queries/stg_transaction_fintech.sql), with two changes:
#   1. it reads the micro-batch (landing_batch) instead of the landing table
#   2. it computes two hashes instead of one: txn_hash_diff leaves out transaction_status,
#      and status_hash_diff covers only transaction_status
STAGING_SQL = """
SELECT
    unhex(sha2(upper(trim(payload:transaction_ref::STRING)), 256)) AS transaction_hk,
    trim(payload:transaction_ref::STRING)                          AS transaction_bk,
    payload:status_timestamp::TIMESTAMP                            AS applied_dts,
    'KAFKA:PAYMENTS.TRANSACTION.POSTED'                            AS record_source,
    unhex(sha2(concat_ws('||',
        coalesce(to_json(payload:value_date),             '^^'),
        coalesce(to_json(payload:amount),                 '^^'),
        coalesce(to_json(payload:currency),               '^^'),
        coalesce(to_json(payload:transaction_type),       '^^'),
        coalesce(to_json(payload:channel),                '^^'),
        coalesce(to_json(payload:merchant_category_code), '^^')), 256)) AS txn_hash_diff,
    unhex(sha2(coalesce(to_json(payload:transaction_status), '^^'), 256)) AS status_hash_diff,
    try_variant_get(payload, '$.transaction_status', 'STRING')     AS transaction_status,
    try_variant_get(payload, '$.value_date',         'DATE')       AS value_date,
    try_variant_get(payload, '$.amount',             'DECIMAL(18,4)') AS transaction_amount,
    try_variant_get(payload, '$.currency',           'STRING')     AS transaction_currency,
    try_variant_get(payload, '$.transaction_type',   'STRING')     AS transaction_type,
    try_variant_get(payload, '$.channel',            'STRING')     AS channel,
    payload
FROM landing_batch
WHERE payload:transaction_ref::STRING IS NOT NULL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY upper(trim(payload:transaction_ref::STRING)),
                 payload:status_timestamp::TIMESTAMP
    ORDER BY _landing_ts DESC) = 1
"""

def insert_changes(staged, table, columns, batch_id):
    last_known = (staged.sparkSession.table(table)
        .filter(F.expr("load_dts >= current_timestamp() - INTERVAL 7 DAYS"))
        .groupBy("transaction_hk")
        .agg(F.max_by("hash_diff", F.struct("load_dts", "applied_dts"))
              .alias("last_hash")))

    by_key = Window.partitionBy("transaction_hk").orderBy("applied_dts")
    compare_to = F.coalesce("prev_hash", "last_hash")

    changes = (staged.select(*columns)
        .withColumn("prev_hash", F.lag("hash_diff").over(by_key))
        .join(last_known, "transaction_hk", "left")
        .filter(compare_to.isNull() | (compare_to != F.col("hash_diff")))
        .select(*columns))

    (changes.write.format("delta").mode("append")
        .option("txnAppId", table)
        .option("txnVersion", batch_id)
        .saveAsTable(table))

def load_fintech_satellites(landing_batch, batch_id):
    spark = landing_batch.sparkSession
    landing_batch.createOrReplaceTempView("landing_batch")
    load_dts = datetime.now(timezone.utc)

    staged = (spark.sql(STAGING_SQL)
              .withColumn("load_dts", F.lit(load_dts).cast("timestamp"))
              .persist())

    insert_changes(staged.withColumn("hash_diff", F.col("txn_hash_diff")),
                   "omnifin.raw_vault.sat_transaction_fintech",
                   ["transaction_hk", "load_dts", "applied_dts", "record_source",
                    "hash_diff", "transaction_status", "value_date",
                    "transaction_amount", "transaction_currency",
                    "transaction_type", "channel", "payload"], batch_id)

    insert_changes(staged.withColumn("hash_diff", F.col("status_hash_diff")),
                   "omnifin.raw_vault.sat_transaction_fintech_status",
                   ["transaction_hk", "load_dts", "applied_dts", "record_source",
                    "hash_diff", "transaction_status"], batch_id)
    staged.unpersist()

(spark.readStream.table("omnifin.landing.kafka_transaction")
    .writeStream
    .foreachBatch(load_fintech_satellites)
    .option("checkpointLocation",
            "/Volumes/omnifin/landing/_checkpoints/raw_vault_fintech_satellites/")
    .trigger(processingTime="1 minute")
    .start())
