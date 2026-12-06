# Olist E-Commerce 360° Data Warehouse on Snowflake

An automated, incremental data warehouse built in Snowflake on the public [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). New CSV files are ingested on a schedule, cleansed and versioned with **SCD Type 2**, and exposed as **star-schema** and **normalised (snowflake-schema)** views for Power BI.

**Contents:** [Problem statement](#problem-statement) · [Architecture](#architecture) · [How it works](#how-it-works) · [Incoming files](#incoming-file-naming) · [Data model](#data-model) · [Repository](#repository-structure) · [Setup](#setup-and-run-order) · [Operating](#operating-the-pipeline) · [Design decisions](#key-design-decisions) · [Validation](#validation) · [Roadmap](#roadmap)

---

## Problem statement

Olist is a Brazilian marketplace. Its public dataset is about 100,000 orders (2016–2018) split across **nine CSV files**. In that form it cannot answer business questions reliably, and it is awkward to keep up to date:

| Problem | Consequence |
|---|---|
| Data is spread over nine flat files | Every analysis has to re-join and re-clean it by hand |
| Every value is text; dates and amounts are not typed | Wrong sorting and arithmetic, silent errors |
| Some files hold duplicates; a few keys are not what they look like (`customer_id` is per order, `review_id` repeats) | Double counting, wrong customer and review counts |
| No history: a changed record overwrites the old one | Cannot see how an order or customer changed over time |
| Geolocation has about 1,000,000 rows for about 19,000 zip prefixes | Cannot be joined to customers or sellers as it is |
| New files arrive later and are loaded manually | Re-reading everything each time is slow, and re-loading creates duplicates |
| No analytical model | Power BI would need custom logic for every report |

**Goal:** a repeatable pipeline that loads each new file once, keeps full history of changes, rejects and logs what it cannot load, and presents clean, typed, current data as a model that supports analysis of sales, delivery performance (days to deliver, delay against the estimate), payments, reviews, sellers and products.

---

## Architecture

```mermaid
flowchart LR
    A[CSV files] -->|upload| B[LANDING<br/>internal stage]
    B -->|COPY INTO<br/>new files only| C[RAW_DATA<br/>Bronze: text + lineage]
    C -->|new rows only<br/>watermark| D[TRANSFORMED_DATA<br/>Silver: typed, SCD Type 2]
    C -. unchanged rows .-> E[ERROR<br/>REJECTED_RECORDS]
    D --> F[REPORTING_STAR<br/>views]
    D --> G[REPORTING_NORMALIZED<br/>views]
    F --> H[Power BI]
    G --> H
    T[Scheduled task<br/>T_RUN_PIPELINE] -->|CALL| P[SP_RUN_PIPELINE]
    P --> I[SP_INGEST_RAW]
    P --> L[SP_LOAD_TRANSFORMED]
    I -.-> C
    L -.-> D
    P -. logs .-> K[CONTROL<br/>ETL_BATCH_LOG<br/>ETL_WATERMARK]
```

This is a **medallion** layout: Bronze (raw, as received) → Silver (clean, typed, versioned) → Gold (reporting views).

### Schemas (database `ECOM_DWH_DEV`)

| Schema | Layer | Purpose |
|---|---|---|
| `LANDING` | Ingestion | CSV file format `FF_OLIST_CSV` and internal stage `STG_RAW_OLIST` where files arrive |
| `RAW_DATA` | Bronze | One table per CSV, every column as text, plus lineage columns. Append-only; never modified |
| `TRANSFORMED_DATA` | Silver | Typed, deduplicated tables with SCD Type 2 history |
| `ERROR` | Quality | `REJECTED_RECORDS`: rows that were not loaded, with the reason and the raw record |
| `CONTROL` | Metadata | `ETL_BATCH_LOG` (what ran, counts, errors), `ETL_WATERMARK` (how far each table has been read), the scheduled task and `SP_RUN_PIPELINE` |
| `REPORTING_STAR` | Gold | Star schema: dimension and fact views |
| `REPORTING_NORMALIZED` | Gold | Snowflake schema: normalised dimension and fact views |

---

## How it works

One scheduled task runs the whole flow. Each run:

1. **Task fires** on its schedule (default: daily at 02:00 India time) and calls `CONTROL.SP_RUN_PIPELINE()`.
2. **Ingest (`SP_INGEST_RAW`).** Runs `COPY INTO` for the nine Bronze tables. Snowflake remembers which files it already loaded, so only **new files** are read. Every row gets lineage columns: `_SOURCE_FILE`, `_FILE_ROW_NUMBER`, `_FILE_LAST_MODIFIED` and `_LOADED_AT`.
3. **Transform (`SP_LOAD_TRANSFORMED`).** Calls the nine `SP_LOAD_*` procedures in dependency order: reference tables first (geolocation, customers, sellers, category translation, products), then orders, then order items, payments and reviews.
4. **Inside each table procedure:**
   1. Read only Bronze rows with `_LOADED_AT` after the table's **watermark** (incremental).
   2. Convert text to proper types (`TRY_TO_*`, so a bad value becomes NULL instead of failing the load).
   3. **Deduplicate:** keep the newest row per business key.
   4. Compute a **hash** of the business columns and compare it with the hash of the current (active) Silver row.
   5. **Unchanged** → not loaded, logged to `ERROR.REJECTED_RECORDS`.
   6. **New or changed** → one `MERGE` closes the old version (`_ENDED_AT = now`) and inserts the new one (`_ENDED_AT = NULL`).
   7. The reject log, the `MERGE` and the watermark move happen in **one transaction**, so a failure leaves nothing half-done and the same rows are retried next run.
   8. A row in `CONTROL.ETL_BATCH_LOG` records start, end, status, and counts received / inserted / rejected, or the error message.
5. **Reporting.** The Gold schemas are standard views over the **active** Silver rows (`_ENDED_AT IS NULL`), so they are always current. There is nothing to refresh; Power BI only needs its own dataset refresh.

### SCD Type 2 example

An order moves from `approved` to `delivered`. Both versions are kept:

| ORDER_ID | ORDER_STATUS | _CREATED_AT | _ENDED_AT | Meaning |
|---|---|---|---|---|
| A1 | approved | 2026-12-01 02:00 | 2026-12-03 02:00 | old version, closed |
| A1 | delivered | 2026-12-03 02:00 | NULL | current version |

Reporting reads only rows where `_ENDED_AT IS NULL`. History queries read all rows.

---

## Incoming file naming

The ingest patterns look for the dataset name anywhere in the file name:

```
.*olist_orders_dataset.*\.csv(\.gz)?
```

**Rules for new files**

- Keep the original dataset name inside the name and add a date, for example `olist_orders_dataset_20261206.csv` or `olist_customers_dataset_20261206.csv`. The category file is `product_category_name_translation_20261206.csv`.
- **Never reuse a file name.** Snowflake skips files it has already loaded (it remembers them for 64 days), so a corrected file with the same name is ignored. Give the corrected file a new name.
- A new file may repeat rows already loaded. That is safe: unchanged rows are detected by hash and rejected, and only real changes create a new version.
- Upload to the stage `@LANDING.STG_RAW_OLIST` using Snowsight, the VS Code Snowflake extension, or `snow stage copy`.

---

## Data model

### Bronze (`RAW_DATA`)

| Table | Source file | Rows loaded initially |
|---|---|---|
| `RAW_CUSTOMERS` | `olist_customers_dataset` | 99,441 |
| `RAW_GEOLOCATION` | `olist_geolocation_dataset` | 1,000,163 |
| `RAW_ORDERS` | `olist_orders_dataset` | 99,441 |
| `RAW_ORDER_ITEMS` | `olist_order_items_dataset` | 112,650 |
| `RAW_ORDER_PAYMENTS` | `olist_order_payments_dataset` | 103,886 |
| `RAW_ORDER_REVIEWS` | `olist_order_reviews_dataset` | 99,224 |
| `RAW_PRODUCTS` | `olist_products_dataset` | 32,951 |
| `RAW_SELLERS` | `olist_sellers_dataset` | 3,095 |
| `RAW_CATEGORY_TRANSLATION` | `product_category_name_translation` | 71 |

### Silver (`TRANSFORMED_DATA`): business key and version columns

Every table has `_CREATED_AT` and `_ENDED_AT` (geolocation: `CREATED_AT`, `ENDED_AT`), plus the Bronze lineage columns.

| Table | Business key |
|---|---|
| `CUSTOMERS` | `CUSTOMER_ID` |
| `ORDERS` | `ORDER_ID` |
| `ORDER_ITEMS` | `ORDER_ID` + `ORDER_ITEM_ID` |
| `ORDER_PAYMENTS` | `ORDER_ID` + `PAYMENT_SEQUENTIAL` |
| `ORDER_REVIEWS` | `REVIEW_ID` + `ORDER_ID` |
| `PRODUCTS` | `PRODUCT_ID` |
| `SELLERS` | `SELLER_ID` |
| `CATEGORY_TRANSLATION` | `PRODUCT_CATEGORY_NAME` |
| `GEOLOCATION` | zip prefix + latitude + longitude |

### Gold: reporting views

| Star schema (`REPORTING_STAR`) | Normalised schema (`REPORTING_NORMALIZED`) |
|---|---|
| `V_DIM_CUSTOMER`, `V_DIM_PRODUCT` (with English category), `V_DIM_SELLER`, `V_DIM_DATE` | Same, plus `V_DIM_CATEGORY` and `V_DIM_GEOGRAPHY` kept as separate tables |
| `V_FACT_ORDERS` (date keys, `DELIVERY_DAYS`, `DELIVERY_DELAY_DAYS`, `ORDER_COUNT`) | `V_FACT_ORDERS` |
| `V_FACT_ORDER_ITEMS` (`PRICE`, `FREIGHT_VALUE`, `ITEM_TOTAL_VALUE`, `ITEM_COUNT`) | `V_FACT_ORDER_ITEMS` |
| `V_FACT_PAYMENTS` (`PAYMENT_VALUE`, installments, `PAYMENT_COUNT`) | `V_FACT_PAYMENTS` |
| `V_FACT_REVIEWS` (`REVIEW_SCORE`, `REVIEW_COUNT`) | `V_FACT_REVIEWS` |

The date dimension covers order, review and shipping-limit dates.

---

## Repository structure

```
sql scripts/
├── 00 Setup/
│   ├── 01_creating_database_schemas.sql   database + the 7 schemas
│   ├── 02_roles_setup.sql                 grants for SYSADMIN (objects, procedures, tasks, EXECUTE TASK)
│   ├── 03_logging_tables_creation.sql     CONTROL.ETL_BATCH_LOG
│   └── 04_watermark_table.sql             CONTROL.ETL_WATERMARK (+ seed statement)
├── 01 Ingestion/
│   ├── 01_landing.sql                     file format + internal stage
│   ├── 02_raw_data_tables.sql             nine Bronze tables
│   ├── 03_raw_data_loading.sql            the nine COPY INTO statements (one-off / reference)
│   ├── 04_validate_raw_data.sql           Bronze row counts
│   ├── 05_profile_raw_data.sql            profiling queries
│   ├── 06_profile_followup.sql            follow-up profiling
│   └── 07_sp_ingest_raw.sql               SP_INGEST_RAW: the COPY statements as a procedure
├── 02 Transformations/
│   ├── 01_silver_tables.sql               Silver DDL + ERROR.REJECTED_RECORDS
│   ├── 02_load_tables/                    original per-table SCD Type 2 scripts (01 to 09), kept for reference
│   ├── 03_transformed_data_validation.sql data-quality checks on Silver
│   ├── 04_procedures/                     sp_load_<table>.sql x 9: the scripts above as procedures
│   └── 05_sp_load_transformed.sql         SP_LOAD_TRANSFORMED: runs the nine in order
├── 03 Reporting or Conformed Data/
│   ├── 01_star_schema/                    star views + validation
│   └── 02_normalized_schema/              normalised views + validation
└── 04 Orchestration/
    ├── 01_sp_run_pipeline.sql             SP_RUN_PIPELINE: ingest, then transform
    └── 02_task_run_pipeline.sql           the scheduled task T_RUN_PIPELINE
data/raw/                                  the nine Olist CSV files (initial load)
```

| Object | What it contains |
|---|---|
| `SP_LOAD_<TABLE>` (9) | Incremental SCD Type 2 load for one table: read window, type conversion, dedupe, hash compare, reject log, `MERGE`, watermark, batch log |
| `SP_LOAD_TRANSFORMED` | Calls the nine table procedures in order; stops and fails if one fails |
| `SP_INGEST_RAW` | The nine `COPY INTO` statements with the file patterns above |
| `SP_RUN_PIPELINE` | `SP_INGEST_RAW`, then `SP_LOAD_TRANSFORMED` |
| `T_RUN_PIPELINE` | Scheduled task that calls `SP_RUN_PIPELINE` |

---

## Setup and run order

**Prerequisites:** a Snowflake account, the `ACCOUNTADMIN` and `SYSADMIN` roles, and a warehouse named `ECOM_DEV` (the scripts use it; create it before running them).

| Step | Script | Role |
|---|---|---|
| 1 | `00 Setup/01_creating_database_schemas.sql` | ACCOUNTADMIN, then SYSADMIN |
| 2 | `00 Setup/02_roles_setup.sql` | ACCOUNTADMIN |
| 3 | `00 Setup/03_logging_tables_creation.sql` | SYSADMIN |
| 4 | `00 Setup/04_watermark_table.sql` (creates the table only) | SYSADMIN |
| 5 | `01 Ingestion/01_landing.sql`, `02_raw_data_tables.sql` | SYSADMIN |
| 6 | `02 Transformations/01_silver_tables.sql` | SYSADMIN |
| 7 | Seed the watermarks (below) | SYSADMIN |
| 8 | Create the 12 procedures: `01 Ingestion/07_sp_ingest_raw.sql`, `02 Transformations/04_procedures/*`, `05_sp_load_transformed.sql`, `04 Orchestration/01_sp_run_pipeline.sql` | SYSADMIN |
| 9 | Upload the CSVs to `@LANDING.STG_RAW_OLIST` | any |
| 10 | `CALL CONTROL.SP_RUN_PIPELINE();` (first full load) | SYSADMIN |
| 11 | `03 Reporting or Conformed Data/` views, then their validation scripts | SYSADMIN |
| 12 | `04 Orchestration/02_task_run_pipeline.sql` (test the task, then resume it) | SYSADMIN |

**Seed the watermarks for a new install** (step 7). The epoch date makes the first run read everything:

```sql
INSERT INTO CONTROL.ETL_WATERMARK (TABLE_NAME, LAST_LOADED_AT)
SELECT column1, '1970-01-01'::TIMESTAMP_LTZ
FROM VALUES ('RAW_CUSTOMERS'), ('RAW_GEOLOCATION'), ('RAW_ORDERS'), ('RAW_ORDER_ITEMS'),
            ('RAW_ORDER_PAYMENTS'), ('RAW_ORDER_REVIEWS'), ('RAW_PRODUCTS'), ('RAW_SELLERS'),
            ('RAW_CATEGORY_TRANSLATION');
```

If Silver is already loaded from everything in Bronze, seed with `MAX(_LOADED_AT)` of each Bronze table instead (the commented block in `04_watermark_table.sql`), otherwise the first run re-reads all of Bronze and logs every unchanged row as rejected.

---

## Operating the pipeline

```sql
-- run everything now
CALL CONTROL.SP_RUN_PIPELINE();

-- what happened (status, counts, errors)
SELECT BATCH_ID, PIPELINE_NAME, START_TIME, END_TIME, STATUS,
       RECORDS_RECEIVED, RECORDS_INSERTED, RECORDS_REJECTED, ERROR_MESSAGE
FROM CONTROL.ETL_BATCH_LOG ORDER BY BATCH_ID DESC LIMIT 20;

-- how far each table has been read
SELECT * FROM CONTROL.ETL_WATERMARK;

-- task runs
SELECT NAME, STATE, SCHEDULED_TIME, COMPLETED_TIME, ERROR_MESSAGE
FROM TABLE(ECOM_DWH_DEV.INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'T_RUN_PIPELINE'))
ORDER BY SCHEDULED_TIME DESC LIMIT 10;

-- pause / resume the schedule
ALTER TASK CONTROL.T_RUN_PIPELINE SUSPEND;
ALTER TASK CONTROL.T_RUN_PIPELINE RESUME;
```

Every task run starts the warehouse (60-second minimum billing), so keep the schedule modest and suspend the task when the project is idle.

**If a run fails:** the failing procedure's row in `ETL_BATCH_LOG` shows `FAILED` with the error text. Its transaction is rolled back and its watermark did not move, so after fixing the cause, run `CALL CONTROL.SP_RUN_PIPELINE();` again and it continues from the same point.

---

## Key design decisions

**Bronze keeps everything as text.** A bad value can never fail a load; types are applied in Silver. Bronze is append-only, so it is the permanent record.

**Incremental loading in both layers.** Bronze skips files it already loaded. Silver reads only rows whose `_LOADED_AT` is after a per-table watermark, and the watermark moves forward in the same transaction as the data it covers.

**SCD Type 2 with hash comparison and one `MERGE`.** Change detection compares `SHA2(TO_JSON(ARRAY_CONSTRUCT(business columns)), 256)` of the incoming row and the active row. The hash covers business columns only, never load metadata, and is NULL-safe. Each changed record appears twice in the merge source: an `EXPIRE` row (matches the active row and closes it) and an `INSERT` row (never matches, so it is inserted).

**Newest-wins deduplication happens before the comparison.** If one batch holds two versions of a record, only the newest is compared with the active row, so an older version can never overwrite a newer one.

**No surrogate keys.** History is found through the business key plus `_ENDED_AT IS NULL`. Snowflake does not enforce primary or foreign keys, so they would only be documentation.

**Timestamp types.** Business timestamps from the CSVs (order dates, review dates, shipping limit date) are `TIMESTAMP_NTZ`: they are local Brazil times with no timezone, so they are never shifted by the session timezone. Technical timestamps (`_LOADED_AT`, `_CREATED_AT`, `_ENDED_AT`, `_FILE_LAST_MODIFIED`, log and watermark times) are `TIMESTAMP_LTZ`: they are real instants taken from `CURRENT_TIMESTAMP()` or file metadata.

**Gold layer is standard views.** They store no data, cost nothing to keep, and always show current rows. Materialised views cannot join, and the model needs joins.

**Stored procedures with logging.** A task can only run one statement. Procedures give each table its own log row, error capture and transaction.

---

## What profiling found

Results of `05_profile_raw_data.sql` and `06_profile_followup.sql`:

- `customer_id` is per order: 99,441 distinct ids for 96,096 distinct `customer_unique_id`s.
- `review_id` is not unique (98,410 distinct in 99,224 rows); `review_id` + `order_id` is.
- No orphan rows between the main tables; no values failed type conversion.
- 775 orders have no items.
- 2 product categories have no English translation; 610 products have no category.
- Geolocation has about 1M rows for 19,015 zip prefixes, so it cannot join to customers or sellers as it is.
- 8 orders are `delivered` with no delivery date; 6 are not `delivered` but have one.

---

## Validation

- `01 Ingestion/04_validate_raw_data.sql`: Bronze row counts for all nine tables.
- `02 Transformations/03_transformed_data_validation.sql`: five sections, each expected to return zero rows: NULL business keys, duplicate active keys, invalid `_ENDED_AT` / `_CREATED_AT` sequences, referential integrity between active rows, and business rules (review score 1 to 5, numeric values).
- `03 Reporting or Conformed Data/*/02_validation_*.sql`: checks on the reporting views, including facts that have no matching current dimension row.

---

## Known limitations

- Validation scripts must be run and read by hand; they do not yet stop the pipeline.
- `01_silver_tables.sql` still declares `PRIMARY KEY` / `FOREIGN KEY` constraints. Snowflake does not enforce them, and with SCD Type 2 a key legitimately appears more than once (one closed row per old version), so treat them as documentation only.
- Geolocation keeps one active row per zip + latitude + longitude (many rows per zip prefix), so customer and seller locations are not resolved to one coordinate yet.
- The raw CSVs are committed to the repository (about 130 MB); they are only needed for the first upload.

## Roadmap

- [x] Bronze ingestion with `COPY INTO` and lineage columns
- [x] Data profiling
- [x] SCD Type 2 loads with `MERGE` for all nine tables
- [x] Incremental loading in Bronze and Silver (watermark)
- [x] Star and normalised reporting views
- [x] Stored procedures, batch logging and a scheduled task
- [ ] Validation that fails the run
- [ ] Unique geolocation grain (one row per zip prefix)
- [ ] Separate roles (loader, analyst, Power BI reader)
- [ ] Power BI model and dashboards

## Tech stack

Snowflake (SQL, stored procedures, tasks, internal stages), Git / GitHub, VS Code, Power BI.