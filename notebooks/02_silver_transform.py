# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver transforms (PySpark)
# MAGIC
# MAGIC Dedupe each Bronze table on its business key, keeping the latest
# MAGIC `updated_at`, apply the conformed types, and derive the order amount.
# MAGIC Validation runs before this step in the job: records that fail the
# MAGIC schema checks are written to the quarantine table with their reasons
# MAGIC and never reach Silver (see `medallion.validation`).
# MAGIC
# MAGIC The local equivalent is `medallion.transforms_local.build_silver`.

# COMMAND ----------

from medallion.config import load_config
from medallion.schema import ORDER_STATUSES
from medallion.spark_transforms import bronze_to_silver_spark

config = load_config("config/pipeline.json")

# COMMAND ----------

for logical_table in ("products", "orders", "returns"):
    bronze_to_silver_spark(
        spark,
        config,
        logical_table,
        valid_statuses=ORDER_STATUSES if logical_table == "orders" else None,
    )
    print(f"silver ready: {config.qualified('silver', logical_table)}")
