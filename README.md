# Olist E-Commerce 360° Data Warehouse on Snowflake

An automated, incremental data warehouse built in Snowflake on the public [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). New CSV files are ingested on a schedule, cleansed and versioned with **SCD Type 2**, and exposed as **star-schema** and **normalised (snowflake-schema)** views for Power BI, where a three-page report covers sales, delivery performance, products and sellers.

**Contents:** [Problem statement](#problem-statement) · [Architecture](#architecture) · [How it works](#how-it-works) · [Incoming files](#incoming-file-naming) · [Data model](#data-model) · [Repository](#repository-structure) · [Setup](#setup-and-run-order) · [Operating](#operating-the-pipeline) · [Design decisions](#key-design-decisions) · [Validation](#validation) · [Power BI report](#power-bi-report) · [Roadmap](#roadmap)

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
    P --> V[SP_VALIDATE_PIPELINE]
    V -. reads .-> D
    I -.-> C
    L -.-> D
    P -. logs .-> K[CONTROL<br/>ETL_BATCH_LOG<br/>ETL_WATERMARK<br/>DQ_CHECK / DQ_CHECK_RESULT]
```

This is a **medallion** layout: Bronze (raw, as received) → Silver (clean, typed, versioned) → Gold (reporting views).

### Schemas (database `ECOM_DWH_DEV`)

| Schema | Layer | Purpose |
|---|---|---|
| `LANDING` | Ingestion | CSV file format `FF_OLIST_CSV` and internal stage `STG_RAW_OLIST` where files arrive |
| `RAW_DATA` | Bronze | One table per CSV, every column as text, plus lineage columns. Append-only; never modified |
| `TRANSFORMED_DATA` | Silver | Typed, deduplicated tables with SCD Type 2 history |
| `ERROR` | Quality | `REJECTED_RECORDS`: rows that were not loaded, with the reason and the raw record |
| `CONTROL` | Metadata | `ETL_BATCH_LOG` (what ran, counts, errors), `ETL_WATERMARK` (how far each table has been read), `DQ_CHECK` and `DQ_CHECK_RESULT` (data-quality checks and their results), the scheduled task, `SP_RUN_PIPELINE` and `SP_VALIDATE_PIPELINE` |
| `REPORTING_STAR` | Gold | Star schema: dimension and fact views |
| `REPORTING_NORMALIZED` | Gold | Snowflake schema: normalised dimension and fact views |

---

## How it works

One scheduled task runs the whole flow. Each run:

1. **Task fires** on its schedule (default: daily at 02:00 India time) and calls `CONTROL.SP_RUN_PIPELINE()`.
2. **Ingest (`SP_INGEST_RAW`).** Runs `COPY INTO` for the nine Bronze tables. Snowflake remembers which files it already loaded, so only **new files** are read. Every row gets lineage columns: `_SOURCE_FILE`, `_FILE_ROW_NUMBER`, `_FILE_LAST_MODIFIED` and `_LOADED_AT`.
3. **Transform (`SP_LOAD_TRANSFORMED`).** Calls the nine `SP_LOAD_*` procedures in dependency order: reference tables first (geolocation, customers, sellers, category translation, products), then orders, then order items, payments and reviews.
4. **Inside each table procedure:**
   1. Read only Bronze rows with `_LOADED_AT` after the table's **watermark** (incremental). Silver keeps its own watermark row per table, named after the Silver table (`ORDERS`, `CUSTOMERS`, ...). A table with no row yet starts from 1900-01-01, so the first run reads everything.
   2. Convert text to proper types (`TRY_TO_*`, so a bad value becomes NULL instead of failing the load).
   3. **Deduplicate:** keep the newest row per business key.
   4. Compute a **hash** of the business columns and compare it with the hash of the current (active) Silver row.
   5. **Unchanged** → not loaded, logged to `ERROR.REJECTED_RECORDS`.
   6. **New or changed** → one `MERGE` closes the old version (`_ENDED_AT = now`) and inserts the new one (`_ENDED_AT = NULL`).
   7. The reject log, the `MERGE` and the watermark move happen in **one transaction**, so a failure leaves nothing half-done and the same rows are retried next run.
   8. A row in `CONTROL.ETL_BATCH_LOG` records start, end, status, and counts received / inserted / rejected, or the error message.
5. **Validate (`SP_VALIDATE_PIPELINE`).** Runs the 49 checks stored in `CONTROL.DQ_CHECK` (36 `ERROR`, 13 `WARN`) and writes one row per check to `CONTROL.DQ_CHECK_RESULT`. If any `ERROR` check finds bad rows, or a check cannot run, the procedure raises an error, so the pipeline run and the task show as **FAILED**. `WARN` failures are recorded but do not fail the run.
6. **Reporting.** The Gold schemas are standard views over the **active** Silver rows (`_ENDED_AT IS NULL`), so they are always current. There is nothing to refresh; Power BI only needs its own dataset refresh.

### SCD Type 2 example

An order moves from `approved` to `delivered`. Both versions are kept:

| ORDER_ID | ORDER_STATUS | _CREATED_AT | _ENDED_AT | Meaning |
|---|---|---|---|---|
| A1 | approved | 2026-12-01 02:00 | 2026-12-03 02:00 | old version, closed |
| A1 | delivered | 2026-12-03 02:00 | NULL | current version |

Reporting reads only rows where `_ENDED_AT IS NULL`. History queries read all rows.

---

## Incoming file naming

The ingest patterns expect the original Olist file name, with an optional `.gz`:

```
.*olist_orders_dataset\.csv(\.gz)?
```

The pattern allows any folder in front of the name, but **nothing between the dataset name and `.csv`**. The nine names are `olist_customers_dataset`, `olist_geolocation_dataset`, `olist_orders_dataset`, `olist_order_items_dataset`, `olist_order_payments_dataset`, `olist_order_reviews_dataset`, `olist_products_dataset`, `olist_sellers_dataset` and `product_category_name_translation`.

**Rules for new files**

- Keep the original file name and put each new batch in its **own folder on the stage**, for example `@LANDING.STG_RAW_OLIST/20261206/olist_orders_dataset.csv`. Snowflake tracks files by their full path, so the same name in a new folder is treated as a new file.
- A file name with a date added (`olist_orders_dataset_20261206.csv`) will **not** match. If you prefer that style, add `.*` before `\.csv` in the patterns in `07_sp_ingest_raw.sql` and `03_raw_data_loading.sql`.
- **Never reuse a path.** Snowflake skips files it has already loaded (it remembers them for 64 days), so a corrected file at the same path is ignored.
- A new file may repeat rows already loaded. That is safe: unchanged rows are detected by hash and rejected, and only real changes create a new version.
- Upload with Snowsight, the VS Code Snowflake extension, `snow stage copy <folder> @LANDING.STG_RAW_OLIST/<batch folder>`, or `PUT`.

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
│   ├── 02_roles_setup.sql                 SYSADMIN grants, plus the ECOM_LOADER / ECOM_ANALYST / ECOM_PBI_READER roles
│   ├── 03_logging_tables_creation.sql     CONTROL.ETL_BATCH_LOG
│   └── 04_watermark_table.sql             CONTROL.ETL_WATERMARK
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
│   ├── 03_transformed_data_validation.sql manual data-quality queries on Silver
│   ├── 04_procedures/                     01_ to 09_sp_load_<table>.sql: the scripts above as procedures
│   ├── 05_sp_load_transformed.sql         SP_LOAD_TRANSFORMED: runs the nine in order
│   ├── 06_data_quality_check_setup.sql    CONTROL.DQ_CHECK (49 checks) and DQ_CHECK_RESULT
│   └── 07_sp_validate_pipeline.sql        SP_VALIDATE_PIPELINE: runs the checks, fails the run on errors
├── 03 Reporting or Conformed Data/
│   ├── 01_star_schema/                    star views + validation
│   └── 02_normalized_schema/              normalised views + validation
└── 04 Orchestration/
    ├── 01_sp_run_pipeline.sql             SP_RUN_PIPELINE: ingest, transform, validate
    └── 02_task_run_pipeline.sql           the scheduled task T_RUN_PIPELINE
data/raw/                                  the nine Olist CSV files (initial load)
PBI Report file/                           brazilian_ecommerce_report.pbix (Power BI report, 3 pages)
```

| Object | What it contains |
|---|---|
| `SP_LOAD_<TABLE>` (9) | Incremental SCD Type 2 load for one table: read window, type conversion, dedupe, hash compare, reject log, `MERGE`, watermark, batch log |
| `SP_LOAD_TRANSFORMED` | Calls the nine table procedures in order; stops and fails if one fails |
| `SP_INGEST_RAW` | The nine `COPY INTO` statements with the file patterns above, then one `RAW_*` watermark row per Bronze table (latest `_LOADED_AT`, for monitoring) |
| `SP_VALIDATE_PIPELINE` | Runs every active check in `CONTROL.DQ_CHECK`, stores the results, raises an error if an `ERROR` check fails |
| `SP_RUN_PIPELINE` | `SP_INGEST_RAW`, then `SP_LOAD_TRANSFORMED`, then `SP_VALIDATE_PIPELINE` |
| `T_RUN_PIPELINE` | Scheduled task that calls `SP_RUN_PIPELINE` |

---

## Setup and run order

**Prerequisites:** a Snowflake account, the `ACCOUNTADMIN` and `SYSADMIN` roles, and a warehouse named `ECOM_DEV` (the scripts use it; create it before running them).

| Step | Script | Role |
|---|---|---|
| 1 | `00 Setup/01_creating_database_schemas.sql` | ACCOUNTADMIN, then SYSADMIN |
| 2 | `00 Setup/02_roles_setup.sql` | ACCOUNTADMIN |
| 3 | `00 Setup/03_logging_tables_creation.sql` | SYSADMIN |
| 4 | `00 Setup/04_watermark_table.sql` (creates the table only; no seed needed) | SYSADMIN |
| 5 | `01 Ingestion/01_landing.sql`, `02_raw_data_tables.sql` | SYSADMIN |
| 6 | `02 Transformations/01_silver_tables.sql` | SYSADMIN |
| 7 | `02 Transformations/06_data_quality_check_setup.sql` (checks table) | SYSADMIN |
| 8 | Create the procedures: `01 Ingestion/07_sp_ingest_raw.sql`, `02 Transformations/04_procedures/*`, `05_sp_load_transformed.sql`, `07_sp_validate_pipeline.sql`, then `04 Orchestration/01_sp_run_pipeline.sql` | SYSADMIN |
| 9 | Upload the CSVs to `@LANDING.STG_RAW_OLIST` | SYSADMIN |
| 10 | `CALL CONTROL.SP_RUN_PIPELINE();` (first full load) | SYSADMIN |
| 11 | `03 Reporting or Conformed Data/` views, then their validation scripts | SYSADMIN |
| 12 | `04 Orchestration/02_task_run_pipeline.sql` (creates the task and runs it once, then `ALTER TASK ... RESUME` to start the schedule) | SYSADMIN |

**Watermarks.** Nothing has to be seeded. Each silver procedure reads its row in `CONTROL.ETL_WATERMARK` (named after the Silver table) and falls back to 1900-01-01 when there is none, then writes the row after a successful load. If Silver is already fully loaded and you only want to avoid a re-read, insert each table's row with the latest `_LOADED_AT` of its Bronze table. Otherwise the first run re-reads all of Bronze and logs every unchanged row as rejected.

To start over, truncate the Bronze, Silver and `ERROR.REJECTED_RECORDS` tables, remove the files from the stage, and delete the rows of `CONTROL.ETL_WATERMARK`.

### Roles

`02_roles_setup.sql` creates three roles and grants them to `SYSADMIN`:

| Role | Can do |
|---|---|
| `ECOM_LOADER` | Run the pipeline: use the warehouse, read and write the stage, insert into Bronze, insert and update Silver and `ERROR`, run tasks |
| `ECOM_ANALYST` | Read the reporting views and the Silver tables |
| `ECOM_PBI_READER` | Read the reporting views only; use this role for the Power BI connection |

---

## Operating the pipeline

```sql
-- run everything now
CALL CONTROL.SP_RUN_PIPELINE();

-- what happened (status, counts, errors)
SELECT BATCH_ID, PIPELINE_NAME, START_TIME, END_TIME, STATUS,
       RECORDS_RECEIVED, RECORDS_INSERTED, RECORDS_REJECTED, ERROR_MESSAGE
FROM CONTROL.ETL_BATCH_LOG ORDER BY BATCH_ID DESC LIMIT 20;

-- how far each table has been read (RAW_* = Bronze, plain names = Silver)
SELECT * FROM CONTROL.ETL_WATERMARK ORDER BY TABLE_NAME;

-- latest data-quality results
SELECT * FROM CONTROL.DQ_CHECK_RESULT
WHERE BATCH_ID = (SELECT MAX(BATCH_ID) FROM CONTROL.DQ_CHECK_RESULT)
ORDER BY STATUS DESC, CHECK_NAME;

-- task runs
SELECT NAME, STATE, SCHEDULED_TIME, COMPLETED_TIME, ERROR_MESSAGE
FROM TABLE(ECOM_DWH_DEV.INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'T_RUN_PIPELINE'))
ORDER BY SCHEDULED_TIME DESC LIMIT 10;

-- pause / resume the schedule
ALTER TASK CONTROL.T_RUN_PIPELINE SUSPEND;
ALTER TASK CONTROL.T_RUN_PIPELINE RESUME;
```

Every task run starts the warehouse (60-second minimum billing), so keep the schedule modest and suspend the task when the project is idle.

**If a run fails:** the failing procedure's row in `ETL_BATCH_LOG` shows `FAILED` with the error text (a failed validation lists the failing checks; details are in `DQ_CHECK_RESULT`). A failed load rolls back and its watermark did not move, so after fixing the cause, run `CALL CONTROL.SP_RUN_PIPELINE();` again and it continues from the same point.

---

## Key design decisions

**Bronze keeps everything as text.** A bad value can never fail a load; types are applied in Silver. Bronze is append-only, so it is the permanent record.

**Incremental loading in both layers.** Bronze skips files it already loaded. Silver reads only rows whose `_LOADED_AT` is after a per-table watermark, and the watermark moves forward in the same transaction as the data it covers. Silver and Bronze keep separate watermark rows, so recording what Bronze holds can never skip rows that Silver has not read yet.

**SCD Type 2 with hash comparison and one `MERGE`.** Change detection compares `SHA2(TO_JSON(ARRAY_CONSTRUCT(business columns)), 256)` of the incoming row and the active row. The hash covers business columns only, never load metadata, and is NULL-safe. Each changed record appears twice in the merge source: an `EXPIRE` row (matches the active row and closes it) and an `INSERT` row (never matches, so it is inserted).

**Newest-wins deduplication happens before the comparison.** If one batch holds two versions of a record, only the newest is compared with the active row, so an older version can never overwrite a newer one.

**No surrogate keys.** History is found through the business key plus `_ENDED_AT IS NULL`. The primary and foreign keys in `01_silver_tables.sql` are documentation only: Snowflake does not enforce them, and under SCD Type 2 a key appears more than once.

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

- **In the pipeline:** `SP_VALIDATE_PIPELINE` runs 49 checks from `CONTROL.DQ_CHECK` after every load (36 `ERROR`, 13 `WARN`): null keys, duplicate active keys, SCD sequence, orphan references, and business rules. An `ERROR` failure, or a check that cannot run, fails the pipeline run.
- `01 Ingestion/04_validate_raw_data.sql`: Bronze row counts for all nine tables.
- `02 Transformations/03_transformed_data_validation.sql`: manual queries on Silver, each expected to return zero rows.
- `03 Reporting or Conformed Data/*/02_validation_*.sql`: checks on the reporting views, including facts with no matching current dimension row. These are run by hand.

---

## Power BI report

The report `PBI Report file/brazilian_ecommerce_report.pbix` reads the eight views of `REPORTING_STAR` and has three pages.

**Connection.** Snowflake connector, **Import** mode, role `ECOM_PBI_READER`, warehouse `ECOM_DEV`, database `ECOM_DWH_DEV`, schema `REPORTING_STAR`. Schedule the dataset refresh after the pipeline's 02:00 India-time run (for example 03:00), since the views only show new data once the pipeline has loaded it.

**Model.** `V_FACT_ORDERS` is the hub. `V_DIM_DATE` connects to it on the purchase date key (the active relationship); the other four date keys are inactive and used with `USERELATIONSHIP`. `V_FACT_ORDERS` filters `V_FACT_ORDER_ITEMS`, `V_FACT_PAYMENTS` and `V_FACT_REVIEWS` on `ORDER_ID`. `V_DIM_CUSTOMER` connects to orders, and `V_DIM_PRODUCT` and `V_DIM_SELLER` connect to order items. `V_DIM_DATE` is marked as the date table and `month_name` is sorted by `month_number`. All measures live in one measures table (`Measure(KPI)`), grouped into display folders.

**Pages**

| Page | Question it answers | Main content |
|---|---|---|
| 1. Executive overview | How is the business doing? | KPI cards (revenue, orders, average order value, average delivery days, review score), revenue and orders by `year_month` with year, quarter and month drill-down, revenue by customer state and by product category, payment type split |
| 2. Delivery performance | Are orders arriving on time, and where not? | Average delivery days, late orders %, average days late, orders delivered; late % by month; delivery-time distribution; average delivery days by state; late-order detail table |
| 3. Products and sellers | What sells, who sells it, who needs attention? | Active sellers, products sold, average price, freight % of price; category treemap with product drill-down; price against review score by category; seller table with revenue, items sold, review score and late %; top states by revenue |

**Measures.** Revenue (`SUM` of `PRICE`), orders (distinct `ORDER_ID`), average order value, average delivery days, late orders % (orders with `DELIVERY_DELAY_DAYS` above 0 divided by orders with a delay value), average days late (late orders only), orders delivered, active sellers (distinct `SELLER_ID`), products sold (distinct `PRODUCT_ID`), average price and freight % of price. Review score and late % by seller or category use `CROSSFILTER` set to both directions between orders and order items, because reviews join to orders and a seller or category filter cannot reach them otherwise.

**Theme.** One light theme across all pages: canvas `#F5F7FA`, white cards, navy `#1F2A44` for titles and header band, teal `#0E8F8A` as the main colour, amber `#F2A900` as the second, and coral `#E4572E` reserved for bad results (late, low score). Font is Segoe UI.

**Notes.** Revenue comes from order items, so cancelled and unavailable orders are included unless the measure filters on order status. The data covers 2016 to 2018, so year-on-year comparisons are only meaningful from 2017.

---

## Known limitations

- The reporting validation scripts have to be run by hand. The Silver checks run inside the pipeline.
- Geolocation keeps one active row per zip + latitude + longitude (many rows per zip prefix), so customer and seller locations are not resolved to one coordinate yet. The foreign keys from customers and sellers to geolocation were removed for that reason.
- Column naming is not fully consistent: geolocation uses `CREATED_AT` / `ENDED_AT` and `_SOURCE_FILE`, the other tables use `_CREATED_AT` / `_ENDED_AT` and `SOURCE_FILE`.
- The raw CSVs are committed to the repository (about 130 MB); they are only needed for the first upload.

## Roadmap

- [x] Bronze ingestion with `COPY INTO` and lineage columns
- [x] Data profiling
- [x] SCD Type 2 loads with `MERGE` for all nine tables
- [x] Incremental loading in Bronze and Silver (watermark)
- [x] Star and normalised reporting views
- [x] Stored procedures, batch logging and a scheduled task
- [x] Validation that fails the run
- [x] Separate roles (loader, analyst, Power BI reader)
- [x] Power BI model and three report pages: executive overview, delivery performance, products and sellers

## Tech stack

Snowflake (SQL, stored procedures, tasks, internal stages), Git / GitHub, VS Code, Power BI.