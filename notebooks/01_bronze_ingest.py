# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze ingestion (Auto Loader)
# MAGIC
# MAGIC Streams new JSON files from the landing volume into the Bronze Delta
# MAGIC table. Auto Loader's checkpoint is what makes this incremental and
# MAGIC idempotent: only files not yet seen are processed, and a restart
# MAGIC resumes where the last run stopped. Bronze stays raw — provenance
# MAGIC columns only, no business logic here.
# MAGIC
# MAGIC The local equivalent is `medallion.ingestion.ingest_landing`.

# COMMAND ----------

from medallion.config import load_config
from medallion.spark_transforms import autoloader_ingest

config = load_config("config/pipeline.json")
checkpoint_root = f"{config.volume_path()}/_checkpoints"

# COMMAND ----------

for logical_table in ("products", "orders", "returns"):
    autoloader_ingest(
        spark,
        config,
        logical_table,
        checkpoint_dir=f"{checkpoint_root}/{logical_table}",
    )
    print(f"bronze ready: {config.qualified('bronze', logical_table)}")
