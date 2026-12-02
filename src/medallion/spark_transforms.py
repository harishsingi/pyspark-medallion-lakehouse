"""PySpark / Databricks transforms — the deployment code paths.

These functions are the Databricks implementation of the same layer logic
that ``transforms_local`` runs locally. They are written against Unity
Catalog three-level names (``catalog.schema.table``) and Delta Lake writes.

They need a Spark session and, for Auto Loader, a Databricks workspace.
They are *not* executed by the local runner or the tests in this repo;
importing this module is safe without PySpark installed — the import
happens inside each function and raises a clear TransformError otherwise.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from .config import PipelineConfig
from .exceptions import TransformError
from .logging_config import get_logger

if TYPE_CHECKING:  # pragma: no cover - typing only
    from pyspark.sql import DataFrame, SparkSession

log = get_logger(__name__)


def _require_spark() -> None:
    try:
        import pyspark  # noqa: F401
    except ImportError as exc:  # pragma: no cover - no Spark in the local VM
        raise TransformError(
            "PySpark is not installed in this environment. These functions are "
            "Databricks deployment code; run them in a workspace, or use the "
            "local runner (transforms_local) which needs only the stdlib."
        ) from exc


def autoloader_ingest(
    spark: "SparkSession",
    config: PipelineConfig,
    logical_table: str,
    checkpoint_dir: str,
) -> None:
    """Stream new landing files into a Bronze Delta table, Auto Loader style.

    ``cloudFiles`` tracks which files have been processed in the checkpoint
    at ``checkpoint_dir`` — the Databricks equivalent of the local
    checkpoint in ``ingestion.ingest_landing``. Bronze stays raw: the only
    columns added are the file name and the ingestion timestamp.
    """
    _require_spark()
    from pyspark.sql import functions as F

    source = f"{config.volume_path()}/{logical_table}/"
    target = config.qualified("bronze", logical_table)
    log.info("autoloader %s -> %s checkpoint=%s", source, target, checkpoint_dir)
    (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", checkpoint_dir)
        .load(source)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .writeStream.format("delta")
        .option("checkpointLocation", checkpoint_dir)
        .outputMode("append")
        .toTable(target)
    )


def bronze_to_silver_spark(
    spark: "SparkSession",
    config: PipelineConfig,
    logical_table: str,
    valid_statuses: tuple[str, ...] | None = None,
) -> None:
    """Dedupe and validate one Bronze table into Silver as a Delta merge.

    The row-number window keeps the latest ``updated_at`` per business key,
    which is the Spark form of the dedupe in ``transforms_local.build_silver``.
    In production this write is a Delta ``MERGE INTO`` (upsert) so re-runs
    and re-deliveries stay idempotent; the overwrite below is the full-refresh
    form used for small conformed tables.
    """
    _require_spark()
    from pyspark.sql import Window, functions as F

    key = config.dedupe_keys[logical_table]
    source = config.qualified("bronze", logical_table)
    target = config.qualified("silver", logical_table)
    log.info("bronze->silver %s -> %s dedupe_key=%s", source, target, key)

    bronze = spark.table(source)
    window = Window.partitionBy(key).orderBy(F.col("updated_at").desc())
    silver = (
        bronze.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_source_file", "_ingest_batch")
    )
    if logical_table == "orders":
        silver = silver.withColumn(
            "amount", F.round(F.col("quantity") * F.col("unit_price"), 2)
        )
        if valid_statuses:
            silver = silver.filter(F.col("status").isin(list(valid_statuses)))
    silver.write.format("delta").mode("overwrite").saveAsTable(target)


def silver_to_gold_spark(spark: "SparkSession", config: PipelineConfig) -> None:
    """Build the Gold star schema (fact + dimensions) from Silver tables.

    Surrogate keys are stable hashes of the business keys, so a Gold rebuild
    produces the same keys for the same inputs — the property the local
    implementation gets from sorted sequential keys.
    """
    _require_spark()
    from pyspark.sql import functions as F

    orders = spark.table(config.qualified("silver", "orders"))
    returns = spark.table(config.qualified("silver", "returns"))
    products = spark.table(config.qualified("silver", "products"))

    dim_product = products.select(
        F.sha2(F.col("product_id"), 256).alias("product_key"),
        "product_id", "product_name", "category",
    )
    dim_customer = (
        orders.groupBy("customer_id")
        .agg(
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date"),
            F.count("*").alias("lifetime_orders"),
        )
        .withColumn("customer_key", F.sha2(F.col("customer_id"), 256))
    )
    dim_date = (
        orders.select(F.col("order_date").alias("date")).distinct()
        .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
        .withColumn("day", F.dayofmonth("date"))
        .withColumn("weekday", F.date_format("date", "EEEE"))
    )

    returned = returns.groupBy("order_id", "product_id").agg(
        F.sum("quantity").alias("returned_quantity")
    )
    fact_orders = (
        orders.join(dim_customer, "customer_id", "left")
        .join(dim_product, "product_id", "left")
        .join(dim_date, orders["order_date"] == dim_date["date"], "left")
        .join(returned, ["order_id", "product_id"], "left")
        .select(
            "order_id", "customer_key", "product_key", "date_key",
            "quantity", "unit_price", "amount", "status",
            F.coalesce("returned_quantity", F.lit(0)).alias("returned_quantity"),
        )
    )

    for name, frame in {
        "dim_customer": dim_customer,
        "dim_product": dim_product,
        "dim_date": dim_date,
        "fact_orders": fact_orders,
    }.items():
        target = f"{config.catalog}.{config.schemas['gold']}.{name}"
        log.info("writing gold table %s", target)
        frame.write.format("delta").mode("overwrite").saveAsTable(target)
