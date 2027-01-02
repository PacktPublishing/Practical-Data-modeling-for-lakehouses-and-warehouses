# Databricks notebook source
# The fraud micromart: one row per device, currency, and five-minute window.
# Run it in a Databricks notebook or job. It can read the sample data of 00_generate_sample_data.py.
# Serverless compute, such as Databricks Free Edition, doesn't accept this trigger:
# replace .trigger(processingTime="1 minute") with .trigger(availableNow=True).
from delta.tables import DeltaTable
from pyspark.sql import functions as F

spark.sql("CREATE SCHEMA IF NOT EXISTS omnifin.micromart")
spark.sql("CREATE SCHEMA IF NOT EXISTS omnifin.landing")
spark.sql("CREATE VOLUME IF NOT EXISTS omnifin.landing._checkpoints")
spark.sql("""
CREATE TABLE IF NOT EXISTS omnifin.micromart.fraud_operations (
  window_start          TIMESTAMP NOT NULL,
  window_end            TIMESTAMP NOT NULL,
  device_id             STRING    NOT NULL,
  transaction_currency  STRING    NOT NULL,
  transaction_count     BIGINT,
  total_amount          DECIMAL(28,4)
)
CLUSTER BY (window_start)
""")

def upsert_windows(windows, batch_id):
    (DeltaTable.forName(windows.sparkSession, "omnifin.micromart.fraud_operations").alias("t")
        .merge(windows.alias("s"),
               """t.window_start = s.window_start AND t.device_id = s.device_id
                  AND t.transaction_currency = s.transaction_currency""")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())

(spark.readStream.table("omnifin.raw_vault.sat_transaction_fintech")
    .selectExpr("applied_dts", "transaction_amount", "transaction_currency",
                "try_variant_get(payload, '$.device_id', 'STRING') AS device_id")
    .filter("device_id IS NOT NULL AND transaction_currency IS NOT NULL")
    .withWatermark("applied_dts", "15 minutes")
    .groupBy(F.window("applied_dts", "5 minutes"), "device_id", "transaction_currency")
    .agg(F.count("*").alias("transaction_count"),
         F.sum("transaction_amount").alias("total_amount"))
    .selectExpr("window.start AS window_start", "window.end AS window_end", "device_id",
                "transaction_currency", "transaction_count", "total_amount")
    .writeStream
    .outputMode("update")
    .foreachBatch(upsert_windows)
    .option("checkpointLocation",
            "/Volumes/omnifin/landing/_checkpoints/micromart_fraud_device_5min/")
    .trigger(processingTime="1 minute")
    .start())
