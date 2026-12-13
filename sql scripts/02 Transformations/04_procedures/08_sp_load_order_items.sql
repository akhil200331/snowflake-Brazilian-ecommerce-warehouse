-- =====================================================
-- SP_LOAD_ORDER_ITEMS
-- SCD Type 2 load: RAW_DATA.RAW_ORDER_ITEMS -> TRANSFORMED_DATA.ORDER_ITEMS
-- Incremental: reads only Bronze rows with _LOADED_AT in (watermark, max]
-- All-or-nothing: reject log + MERGE + watermark move in one transaction
-- Generated from 08_order_items.sql
-- =====================================================
USE ROLE SYSADMIN;
USE WAREHOUSE ECOM_DEV;
USE DATABASE ECOM_DWH_DEV;
USE SCHEMA TRANSFORMED_DATA;

CREATE OR REPLACE PROCEDURE TRANSFORMED_DATA.SP_LOAD_ORDER_ITEMS()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    v_batch_id  NUMBER;
    wm_from     TIMESTAMP_LTZ;
    wm_to       TIMESTAMP_LTZ;
    v_received  NUMBER DEFAULT 0;
    v_rejected  NUMBER DEFAULT 0;
    v_inserted  NUMBER DEFAULT 0;
BEGIN
    -- open a log row
    INSERT INTO CONTROL.ETL_BATCH_LOG (PIPELINE_NAME, STATUS) VALUES ('LOAD_ORDER_ITEMS', 'RUNNING');
    SELECT MAX(BATCH_ID) INTO :v_batch_id
    FROM CONTROL.ETL_BATCH_LOG WHERE PIPELINE_NAME = 'LOAD_ORDER_ITEMS' AND STATUS = 'RUNNING';

    -- incremental window
    -- Transformation watermark
    SELECT COALESCE(
        MAX(LAST_LOADED_AT),
        '1900-01-01 00:00:00'::TIMESTAMP_LTZ
    )
    INTO :wm_from
    FROM CONTROL.ETL_WATERMARK
    WHERE TABLE_NAME = 'ORDER_ITEMS';

    -- Latest available Bronze timestamp
    SELECT MAX(_LOADED_AT)
    INTO :wm_to
    FROM RAW_DATA.RAW_ORDER_ITEMS;

    -- ---------------------------------------------
    -- Staging (temp tables, DDL: must stay outside the transaction)
    -- ---------------------------------------------
    -- ============================================================
    -- ORDER_ITEMS : SCD TYPE 2
    -- BUSINESS KEY: ORDER_ID + ORDER_ITEM_ID
    -- HASH: ALL 7 BUSINESS COLUMNS
    -- ============================================================

    -- A. RAW HASHING
    CREATE OR REPLACE TEMP TABLE STG_ORDER_ITEMS_RAW_HASHING AS
    SELECT
        ORDER_ID,
        ORDER_ITEM_ID,
        PRODUCT_ID,
        SELLER_ID,
        TRY_TO_TIMESTAMP_NTZ(SHIPPING_LIMIT_DATE) as SHIPPING_LIMIT_DATE,
        TRY_TO_DECIMAL(PRICE, 20, 2) AS PRICE,
        TRY_TO_DECIMAL(FREIGHT_VALUE, 20, 2) AS FREIGHT_VALUE,
        _SOURCE_FILE,
        _FILE_ROW_NUMBER,
        _FILE_LAST_MODIFIED,
        _LOADED_AT,

        SHA2(
            TO_JSON(ARRAY_CONSTRUCT(
                ORDER_ID,
                ORDER_ITEM_ID,
                PRODUCT_ID,
                SELLER_ID,
                TRY_TO_TIMESTAMP_NTZ(SHIPPING_LIMIT_DATE),
                try_to_decimal(PRICE,20,2),
                try_to_decimal(FREIGHT_VALUE,20,2)
            )),
            256
        ) AS HASH_KEY_RAW,

        OBJECT_CONSTRUCT_KEEP_NULL(
            'ORDER_ID', ORDER_ID,
            'ORDER_ITEM_ID', ORDER_ITEM_ID,
            'PRODUCT_ID', PRODUCT_ID,
            'SELLER_ID', SELLER_ID,
            'SHIPPING_LIMIT_DATE', SHIPPING_LIMIT_DATE,
            'PRICE', PRICE,
            'FREIGHT_VALUE', FREIGHT_VALUE
        ) AS DATA

    FROM RAW_DATA.RAW_ORDER_ITEMS
    WHERE _LOADED_AT > :wm_from AND _LOADED_AT <= :wm_to;

    -- B. TARGET HASHING (ACTIVE RECORDS)
    CREATE OR REPLACE TEMP TABLE STG_ORDER_ITEMS_TARGET_HASHING AS
    SELECT
        ORDER_ID,
        ORDER_ITEM_ID,
        PRODUCT_ID,
        SELLER_ID,
        SHIPPING_LIMIT_DATE,
        PRICE,
        FREIGHT_VALUE,
        _ENDED_AT,

        SHA2(
            TO_JSON(ARRAY_CONSTRUCT(
                ORDER_ID,
                ORDER_ITEM_ID,
                PRODUCT_ID,
                SELLER_ID,
                SHIPPING_LIMIT_DATE,
                PRICE,
                FREIGHT_VALUE
            )),
            256
        ) AS HASH_KEY_TARGET

    FROM TRANSFORMED_DATA.ORDER_ITEMS
    WHERE _ENDED_AT IS NULL;

    -- C. DEDUPLICATE RAW RECORDS
    CREATE OR REPLACE TEMP TABLE STG_ORDER_ITEMS_DEDUPLICATED AS
    SELECT *
    FROM STG_ORDER_ITEMS_RAW_HASHING
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY ORDER_ID, ORDER_ITEM_ID
        ORDER BY _LOADED_AT DESC, _FILE_ROW_NUMBER DESC
    ) = 1;

    -- D. IDENTIFY UNCHANGED RECORDS
    CREATE OR REPLACE TEMP TABLE STG_ORDER_ITEMS_REJECTED_ROWS AS
    SELECT
        R.*,
        'UNCHANGED RECORD - ALREADY EXISTS IN TARGET' AS REJECT_REASON
    FROM STG_ORDER_ITEMS_DEDUPLICATED R
    INNER JOIN STG_ORDER_ITEMS_TARGET_HASHING T
        ON R.ORDER_ID = T.ORDER_ID
       AND R.ORDER_ITEM_ID = T.ORDER_ITEM_ID
       AND R.HASH_KEY_RAW = T.HASH_KEY_TARGET;

    -- F. CREATE CLEAN RECORDS
    CREATE OR REPLACE TEMP TABLE STG_ORDER_ITEMS_CLEAN_RECORDS AS
    SELECT R.*
    FROM STG_ORDER_ITEMS_DEDUPLICATED R
    WHERE NOT EXISTS (
        SELECT 1
        FROM STG_ORDER_ITEMS_REJECTED_ROWS X
        WHERE R.ORDER_ID = X.ORDER_ID
          AND R.ORDER_ITEM_ID = X.ORDER_ITEM_ID
    );

    -- G. BUILD MERGE SOURCE
    CREATE OR REPLACE TEMP TABLE STG_ORDER_ITEMS_MERGE_SOURCE AS

    -- EXPIRE: Existing active record has changed
    SELECT
        C.*,
        'EXPIRE' AS ACTION
    FROM STG_ORDER_ITEMS_CLEAN_RECORDS C
    INNER JOIN STG_ORDER_ITEMS_TARGET_HASHING T
        ON C.ORDER_ID = T.ORDER_ID
       AND C.ORDER_ITEM_ID = T.ORDER_ITEM_ID
    WHERE C.HASH_KEY_RAW <> T.HASH_KEY_TARGET

    UNION ALL

    -- INSERT: New or changed order item
    SELECT
        C.*,
        'INSERT' AS ACTION
    FROM STG_ORDER_ITEMS_CLEAN_RECORDS C
    WHERE NOT EXISTS (
        SELECT 1
        FROM STG_ORDER_ITEMS_TARGET_HASHING T
        WHERE C.ORDER_ID = T.ORDER_ID
          AND C.ORDER_ITEM_ID = T.ORDER_ITEM_ID
          AND C.HASH_KEY_RAW = T.HASH_KEY_TARGET
    );

    -- counts for the log
    SELECT COUNT(*) INTO :v_received FROM STG_ORDER_ITEMS_RAW_HASHING;
    SELECT COUNT(*) INTO :v_rejected FROM STG_ORDER_ITEMS_REJECTED_ROWS;
    SELECT COUNT(*) INTO :v_inserted FROM STG_ORDER_ITEMS_MERGE_SOURCE WHERE ACTION = 'INSERT';

    -- ---------------------------------------------
    -- All-or-nothing: reject log + MERGE + watermark
    -- ---------------------------------------------
    BEGIN TRANSACTION;

    -- E. INSERT REJECTED RECORDS INTO ERROR TABLE
    INSERT INTO ERROR.REJECTED_RECORDS (
        SOURCE_TABLE,
        BUSINESS_KEY,
        REJECT_REASON,
        RAW_RECORD,
        REJECTED_AT
    )
    SELECT
        'RAW_ORDER_ITEMS',
        ORDER_ID || ' | ' || ORDER_ITEM_ID,
        REJECT_REASON,
        DATA,
        CURRENT_TIMESTAMP()
    FROM STG_ORDER_ITEMS_REJECTED_ROWS;

    -- I. SCD TYPE 2 MERGE
    MERGE INTO TRANSFORMED_DATA.ORDER_ITEMS T
    USING STG_ORDER_ITEMS_MERGE_SOURCE S

    ON  T.ORDER_ID = S.ORDER_ID
    AND T.ORDER_ITEM_ID = S.ORDER_ITEM_ID
    AND T._ENDED_AT IS NULL
    AND S.ACTION = 'EXPIRE'

    -- EXPIRE OLD VERSION
    WHEN MATCHED THEN
        UPDATE SET
            T._ENDED_AT = CURRENT_TIMESTAMP()

    -- INSERT NEW VERSION
    WHEN NOT MATCHED
         AND S.ACTION = 'INSERT' THEN
        INSERT (
            ORDER_ID,
            ORDER_ITEM_ID,
            PRODUCT_ID,
            SELLER_ID,
            SHIPPING_LIMIT_DATE,
            PRICE,
            FREIGHT_VALUE,
            SOURCE_FILE,
            _FILE_ROW_NUMBER,
            _BRONZE_LOADED_AT,
            _CREATED_AT,
            _ENDED_AT
        )
        VALUES (
            S.ORDER_ID,
            S.ORDER_ITEM_ID,
            S.PRODUCT_ID,
            S.SELLER_ID,
            S.SHIPPING_LIMIT_DATE,
            S.PRICE,
            S.FREIGHT_VALUE,
            S._SOURCE_FILE,
            S._FILE_ROW_NUMBER,
            S._LOADED_AT,
            CURRENT_TIMESTAMP(),
            NULL
        );

    -- Update Watermark
    MERGE INTO CONTROL.ETL_WATERMARK T
    USING (
        SELECT
            'ORDER_ITEMS' AS TABLE_NAME,
            :wm_to AS LAST_LOADED_AT
    ) S
    ON T.TABLE_NAME = S.TABLE_NAME

    WHEN MATCHED THEN
        UPDATE SET
            T.LAST_LOADED_AT = S.LAST_LOADED_AT,
            T.UPDATED_AT = CURRENT_TIMESTAMP()

    WHEN NOT MATCHED THEN
        INSERT (
            TABLE_NAME,
            LAST_LOADED_AT,
            UPDATED_AT
        )
        VALUES (
            S.TABLE_NAME,
            S.LAST_LOADED_AT,
            CURRENT_TIMESTAMP()
        );

    COMMIT;

    -- clean up
    -- J. DROP TEMPORARY TABLES
    DROP TABLE IF EXISTS STG_ORDER_ITEMS_RAW_HASHING;

    DROP TABLE IF EXISTS STG_ORDER_ITEMS_TARGET_HASHING;

    DROP TABLE IF EXISTS STG_ORDER_ITEMS_DEDUPLICATED;

    DROP TABLE IF EXISTS STG_ORDER_ITEMS_REJECTED_ROWS;

    DROP TABLE IF EXISTS STG_ORDER_ITEMS_CLEAN_RECORDS;

    DROP TABLE IF EXISTS STG_ORDER_ITEMS_MERGE_SOURCE;

    UPDATE CONTROL.ETL_BATCH_LOG
    SET END_TIME = CURRENT_TIMESTAMP(), STATUS = 'SUCCESS',
        RECORDS_RECEIVED = :v_received, RECORDS_INSERTED = :v_inserted, RECORDS_REJECTED = :v_rejected
    WHERE BATCH_ID = :v_batch_id;

    RETURN 'SUCCESS received=' || v_received || ' inserted=' || v_inserted || ' rejected=' || v_rejected;

EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        UPDATE CONTROL.ETL_BATCH_LOG
        SET END_TIME = CURRENT_TIMESTAMP(), STATUS = 'FAILED', ERROR_MESSAGE = :SQLERRM
        WHERE BATCH_ID = :v_batch_id;
        RAISE;
END;
$$;