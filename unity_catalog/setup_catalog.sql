-- Unity Catalog layout for the medallion lakehouse.
--
-- Three-level namespace: catalog.schema.table. One catalog for this
-- project, one schema per medallion layer, and a managed volume in the
-- Bronze schema where landing files arrive. Run once per workspace /
-- environment (change the catalog name per environment: _dev, _prod).
--
-- Nothing here points at a real workspace: the names are this project's
-- own, and the local runner mirrors the same layout on disk (see README).

CREATE CATALOG IF NOT EXISTS lakehouse_demo
  COMMENT 'Medallion lakehouse demo: orders and returns, synthetic data only';

-- Layer schemas ------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS lakehouse_demo.bronze
  COMMENT 'Raw tables, as-arrived, append-only';
CREATE SCHEMA IF NOT EXISTS lakehouse_demo.silver
  COMMENT 'Cleaned, deduped, validated tables';
CREATE SCHEMA IF NOT EXISTS lakehouse_demo.gold
  COMMENT 'Star schema and analytical marts for BI';

-- Landing volume: Auto Loader reads new files from here --------------------
CREATE VOLUME IF NOT EXISTS lakehouse_demo.bronze.landing_files;

-- Expected tables after the notebooks run ----------------------------------
--   lakehouse_demo.bronze.orders / returns / products   (Delta, raw)
--   lakehouse_demo.silver.orders / returns / products   (Delta, conformed)
--   lakehouse_demo.gold.fact_orders
--   lakehouse_demo.gold.dim_customer / dim_product / dim_date
--   lakehouse_demo.gold.mart_daily_sales / mart_returns_by_reason
