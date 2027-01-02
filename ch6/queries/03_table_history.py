# Databricks notebook source
# What each nightly rebuild of customer_transaction wrote. Run it in a Databricks notebook, after 00_generate_sample_data.py.
# Expected result with the sample data: 30 versions of CREATE OR REPLACE TABLE AS SELECT.
# The sample data is 1,000 times smaller than in the book: multiply rows_written and tb_written by 1,000 to compare.
from delta.tables import DeltaTable
from pyspark.sql import functions as F

(DeltaTable.forName(spark, "omnifin.business_vault.customer_transaction")
   .history(30)
   .select("version", "timestamp", "operation",
           F.col("operationMetrics.numOutputRows").alias("rows_written"),
           (F.col("operationMetrics.numOutputBytes").cast("double")
              / F.pow(F.lit(1024), 4)).alias("tb_written"))
   .orderBy("version")
   .display())
