# PySpark Medallion Lakehouse

A Databricks-style lakehouse project in the medallion pattern: files land in a volume, **Bronze** keeps them raw, **Silver** cleans, dedupes and validates them with PySpark-style transforms, and **Gold** serves a star schema and analytical marts for BI. Unity Catalog provides the namespace (catalog / schema / table / volume) and Delta Lake is the table format on the Databricks path.

All data is synthetic, all code is original and clean-room, and no proprietary code, data, schema names, or internal system details from any employer are included. No company names or real personal data appear anywhere in this repo. The domain is a generic orders-and-returns feed invented for this project.

## What it does

- **Auto Loader-style ingestion:** a checkpoint tracks `filename -> sha256` for every landing file, so each run processes only new files (plus a file re-delivered with changed content). Re-runs are idempotent, and Bronze rows carry provenance: `_source_file`, `_ingest_batch`, `_ingested_at`.
- **Bronze — raw as-arrived:** append-only, no business logic, exactly what the feed sent plus provenance.
- **Silver — cleaned, deduped, validated:** every record is schema-checked; failures go to quarantine with *every* reason attached. Survivors are deduped on the business key keeping the latest `updated_at`, types are normalised, and the order amount is derived once, here.
- **Gold — star schema for BI:** `fact_orders` at one row per order, with `dim_customer`, `dim_product` and `dim_date`, plus flat marts (`mart_daily_sales`, `mart_returns_by_reason`) aggregated from the same Silver tables.
- **Counts everywhere:** rows in / out / rejected / duplicates removed are logged and returned for every layer of every run.
- **Config separated from logic:** catalog, schema, table and dedupe-key names live in `config/pipeline.json` and are strictly validated before any row is read.

## Architecture — Before / After

### Before
One-off notebooks read the whole landing folder every run, cleaned data inline wherever it was needed, and wrote tables that downstream reports quietly disagreed about. A re-delivered file double-counted, a bad record either crashed the job or slipped through, and nobody could say which file a Gold row came from.

### After
Each layer has one job and one owner. Ingestion is checkpointed and incremental, cleaning happens once in Silver with quarantine for anything that fails, and Gold is a conformed star schema whose rows trace back to a named landing file.

```mermaid
flowchart LR
    L[Landing files<br/>volume] -->|Auto Loader-style<br/>checkpoint| B[Bronze<br/>raw + provenance]
    B -->|validate, dedupe| S[Silver<br/>conformed]
    B -.->|failures| Q[Quarantine<br/>record + reasons]
    S --> G[Gold<br/>fact_orders + dims]
    G --> M[Marts<br/>daily sales, returns]
    M --> BI[BI / dashboards]
```

| Earlier issues | Risk | Impact after |
|---|---|---|
| Whole folder re-read every run | Re-delivered files double-counted | Checkpointed ingestion processes only new or changed files |
| Cleaning copied into every notebook | Two reports, two versions of the same number | Cleaning and dedupe happen once, in Silver |
| Bad records crashed jobs or slipped through | Silent bad data in Gold | Quarantine with every reason attached, counts reported |
| No provenance on rows | A wrong Gold row could not be traced | Every Bronze row names its source file and batch |

## Medallion layers

| Layer | Contents | Rules |
|---|---|---|
| Bronze | `orders`, `returns`, `products` exactly as delivered, plus provenance columns | Append-only; never edited; replayable |
| Silver | The same three tables, cleaned | Schema-validated, quarantined failures, deduped by latest `updated_at`, amount derived |
| Gold | `fact_orders`, `dim_customer`, `dim_product`, `dim_date`, `mart_daily_sales`, `mart_returns_by_reason` | One grain per fact row; conformed keys; built only from Silver |

## Unity Catalog layout

One catalog, one schema per layer, one managed volume for landing files. `unity_catalog/setup_catalog.sql` creates exactly this:

```
lakehouse_demo/                      <- catalog
├── bronze/                          <- schema: raw tables
│   ├── orders, returns, products
│   └── landing_files/               <- volume: files arrive here
├── silver/                          <- schema: conformed tables
│   └── orders, returns, products
└── gold/                            <- schema: BI layer
    ├── fact_orders
    ├── dim_customer, dim_product, dim_date
    └── mart_daily_sales, mart_returns_by_reason
```

Every table reference in the PySpark code is a three-level name built from config, for example `lakehouse_demo.silver.orders` — the code never hardcodes a catalog or schema.

## Auto Loader-style ingestion

Databricks Auto Loader tracks processed files in a checkpoint so a stream can resume safely and never re-read a whole folder. The local ingestion module implements the same contract with a JSON checkpoint (`filename -> sha256`):

- Unchanged files are skipped; a second run processes **0** files and changes nothing.
- A new file is picked up incrementally on the next run.
- A file re-delivered under the same name with different content is reprocessed into Bronze; Silver dedupe by latest `updated_at` keeps the result correct.

On Databricks, the equivalent is one call — see `autoloader_ingest` in `src/medallion/spark_transforms.py`, which uses `spark.readStream.format("cloudFiles")` with a `cloudFiles.schemaLocation` checkpoint and writes the Bronze Delta table.

## What runs locally vs what is Databricks code

Honest split — this repo does **not** claim a live Databricks workspace, and nothing here has run against one:

| Part | Runs locally | Databricks deployment code |
|---|---|---|
| Ingestion checkpoint logic | Yes — `medallion.ingestion`, stdlib | `autoloader_ingest` (cloudFiles stream) |
| Bronze -> Silver logic | Yes — `medallion.transforms_local` | `bronze_to_silver_spark` (PySpark + Delta) |
| Silver -> Gold star schema | Yes — `medallion.transforms_local` | `silver_to_gold_spark` (PySpark + Delta) |
| Notebooks in `notebooks/` | No — Databricks notebook source | Yes — entry points for a workspace |
| `unity_catalog/setup_catalog.sql` | No — reference DDL | Yes — run once per workspace |
| `jobs/medallion_job.json` | No — example definition | Yes — import into a workspace |

The local runner and the Spark functions implement the *same* layer contract over the *same* config, schemas and validation rules, so the logic that is tested locally is the logic the notebooks call.

## Setup

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
```

The local runner needs only the standard library; the `.[dev]` extra is just for pytest. PySpark is an optional extra (`pip install -e ".[spark]"`) and is only needed inside a Spark environment.

## Run

```bash
.venv/bin/medallion-run --workdir data --generate   # synthetic landing files, then a full pass
.venv/bin/medallion-run --workdir data               # incremental: processes only new files
PYTHONPATH=src python3 -m medallion.cli --workdir data --generate
.venv/bin/python -m pytest -q                        # or: python3 -m unittest discover -s tests
```

Verified output of a full local pass (synthetic seed data):

```json
{
  "files_seen": 4, "files_processed": 4, "rows_ingested": 105,
  "silver": {
    "products": { "rows_in": 12, "rows_out": 12, "rejected": 0, "duplicates_removed": 0 },
    "orders":   { "rows_in": 84, "rows_out": 80, "rejected": 3, "duplicates_removed": 1 },
    "returns":  { "rows_in": 9,  "rows_out": 8,  "rejected": 1, "duplicates_removed": 0 }
  },
  "gold": { "dim_customer": 20, "dim_product": 12, "dim_date": 36,
            "fact_orders": 80, "mart_daily_sales": 33, "mart_returns_by_reason": 4 }
}
```

The 3 rejected orders are deliberate: a negative quantity, a missing customer, and an unknown status. The 1 duplicate is an order re-delivered with a later `updated_at` and a corrected status — Silver keeps the newer version. A second run reports `files_processed: 0` and changes nothing.

## Project layout

```
config/pipeline.json          catalog / schema / table / dedupe-key config
src/medallion/
  config.py                   strict config loading and validation
  schema.py                   record schemas for orders / returns / products
  validation.py               Silver validation; quarantine reasons
  generate_data.py            deterministic synthetic landing files
  ingestion.py                Auto Loader-style checkpointed ingestion
  transforms_local.py         Bronze -> Silver -> Gold, stdlib runner logic
  spark_transforms.py         PySpark / Delta / Auto Loader deployment paths
  pipeline.py                 local orchestration, per-layer counts
  cli.py                      medallion-run entry point
notebooks/                    Databricks notebook sources (bronze, silver, gold)
unity_catalog/setup_catalog.sql   catalog, schemas and volume DDL
jobs/medallion_job.json       example Databricks Jobs definition (paused schedule)
tests/                        ingestion, dedupe, quarantine, star schema, config
```

## Limitations

- The local runner stores layers as JSONL files, not Delta tables; Delta behaviour (merge, time travel) is described where the Spark code uses it, not simulated locally.
- Local Silver is a full rewrite per run; the Spark path documents the Delta merge (upsert) form used for large tables.
- The Spark functions are written to the documented PySpark / Delta / Auto Loader APIs and are import-safe without PySpark, but they have not been executed against a live workspace from this repo.
- The synthetic catalogue is small by design; nothing here is a performance benchmark.
