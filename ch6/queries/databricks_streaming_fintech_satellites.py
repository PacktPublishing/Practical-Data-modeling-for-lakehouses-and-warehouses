from datetime import datetime, timezone
from pyspark.sql import Window, functions as F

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