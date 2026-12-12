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