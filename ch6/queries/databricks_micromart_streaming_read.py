(spark.readStream.table("omnifin.raw_vault.sat_transaction_fintech")
    .select("transaction_hk", "applied_dts", "device_id",
            "transaction_amount", "channel")
    .withWatermark("applied_dts", "15 minutes")
    .groupBy(F.window("applied_dts", "5 minutes"), "device_id")
    .agg(F.count("*").alias("transaction_count"),
         F.sum("transaction_amount").alias("total_amount"))
    .writeStream
    .outputMode("append")
    .option("checkpointLocation",
            "/Volumes/omnifin/landing/_checkpoints/micromart_fraud_device_5min/")
    .trigger(processingTime="1 minute")
    .toTable("omnifin.micromart.fraud_operations")) 