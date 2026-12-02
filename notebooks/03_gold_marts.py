# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold star schema and marts
# MAGIC
# MAGIC Builds `fact_orders` with `dim_customer`, `dim_product` and `dim_date`
# MAGIC from the Silver tables. Gold is the layer BI tools read: conformed
# MAGIC keys, one grain per fact row, and no raw-feed quirks left to explain.
# MAGIC Analytical marts (daily sales, returns by reason) are small Gold
# MAGIC tables aggregated from the fact, in the same shape as the local
# MAGIC runner produces.
# MAGIC
# MAGIC The local equivalent is `medallion.transforms_local.build_gold`.

# COMMAND ----------

from medallion.config import load_config
from medallion.spark_transforms import silver_to_gold_spark

config = load_config("config/pipeline.json")

# COMMAND ----------

silver_to_gold_spark(spark, config)
print(f"gold ready in {config.catalog}.{config.schemas['gold']}")
