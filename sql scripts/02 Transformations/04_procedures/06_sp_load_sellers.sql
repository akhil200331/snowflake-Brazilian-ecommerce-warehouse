-- =====================================================
-- SP_LOAD_SELLERS
-- SCD Type 2 load: RAW_DATA.RAW_SELLERS -> TRANSFORMED_DATA.SELLERS
-- Incremental: reads only Bronze rows with _LOADED_AT in (watermark, max]
-- All-or-nothing: reject log + MERGE + watermark move in one transaction
-- Generated from 06_sellers.sql
-- =====================================================
USE ROLE SYSADMIN;
USE WAREHOUSE ECOM_DEV;
USE DATABASE ECOM_DWH_DEV;
USE SCHEMA TRANSFORMED_DATA;

CREATE OR REPLACE PROCEDURE TRANSFORMED_DATA.SP_LOAD_SELLERS()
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
    INSERT INTO CONTROL.ETL_BATCH_LOG (PIPELINE_NAME, STATUS) VALUES ('LOAD_SELLERS', 'RUNNING');
    SELECT MAX(BATCH_ID) INTO :v_batch_id
    FROM CONTROL.ETL_BATCH_LOG WHERE PIPELINE_NAME = 'LOAD_SELLERS' AND STATUS = 'RUNNING';

    -- incremental window
    -- Transformation watermark
    SELECT COALESCE(
        MAX(LAST_LOADED_AT),
        '1900-01-01 00:00:00'::TIMESTAMP_LTZ
    )
    INTO :wm_from
    FROM CONTROL.ETL_WATERMARK
    WHERE TABLE_NAME = 'SELLERS';

    -- Latest available Bronze timestamp
    SELECT MAX(_LOADED_AT)
    INTO :wm_to
    FROM RAW_DATA.RAW_SELLERS;

    -- ---------------------------------------------
    -- Staging (temp tables, DDL: must stay outside the transaction)
    -- ---------------------------------------------
    -- ============================================================
    -- SELLERS : SCD TYPE 2
    -- BUSINESS KEY: SELLER_ID
    -- HASH: ALL 4 BUSINESS COLUMNS
    -- ============================================================

    -- A. RAW HASHING
    CREATE OR REPLACE TEMP TABLE STG_SELLERS_RAW_HASHING AS
    SELECT
        SELLER_ID,
        SELLER_ZIP_CODE_PREFIX,
        SELLER_CITY,
        SELLER_STATE,

        _SOURCE_FILE,
        _FILE_ROW_NUMBER,
        _FILE_LAST_MODIFIED,
        _LOADED_AT,

        SHA2(
            TO_JSON(ARRAY_CONSTRUCT(
                SELLER_ID,
                SELLER_ZIP_CODE_PREFIX,
                SELLER_CITY,
                SELLER_STATE
            )),
            256
        ) AS HASH_KEY_RAW,

        OBJECT_CONSTRUCT_KEEP_NULL(
            'SELLER_ID', SELLER_ID,
            'SELLER_ZIP_CODE_PREFIX', SELLER_ZIP_CODE_PREFIX,
            'SELLER_CITY', SELLER_CITY,
            'SELLER_STATE', SELLER_STATE
        ) AS DATA

    FROM RAW_DATA.RAW_SELLERS
    WHERE _LOADED_AT > :wm_from AND _LOADED_AT <= :wm_to;

    -- B. TARGET HASHING
    CREATE OR REPLACE TEMP TABLE STG_SELLERS_TARGET_HASHING AS
    SELECT
        SELLER_ID,
        SELLER_ZIP_CODE_PREFIX,
        SELLER_CITY,
        SELLER_STATE,
        _ENDED_AT,

        SHA2(
            TO_JSON(ARRAY_CONSTRUCT(
                SELLER_ID,
                SELLER_ZIP_CODE_PREFIX,
                SELLER_CITY,
                SELLER_STATE
            )),
            256
        ) AS HASH_KEY_TARGET

    FROM TRANSFORMED_DATA.SELLERS
    WHERE _ENDED_AT IS NULL;

    -- C. DEDUPLICATE RAW RECORDS
    CREATE OR REPLACE TEMP TABLE STG_SELLERS_DEDUPLICATED AS
    SELECT *
    FROM STG_SELLERS_RAW_HASHING
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY SELLER_ID
        ORDER BY _LOADED_AT DESC, _FILE_ROW_NUMBER DESC
    ) = 1;

    -- D. IDENTIFY UNCHANGED RECORDS
    CREATE OR REPLACE TEMP TABLE STG_SELLERS_REJECTED_ROWS AS
    SELECT
        R.*,
        'UNCHANGED RECORD - ALREADY EXISTS IN TARGET' AS REJECT_REASON
    FROM STG_SELLERS_DEDUPLICATED R
    INNER JOIN STG_SELLERS_TARGET_HASHING T
        ON R.SELLER_ID = T.SELLER_ID
       AND R.HASH_KEY_RAW = T.HASH_KEY_TARGET;

    -- F. CLEAN RECORDS
    CREATE OR REPLACE TEMP TABLE STG_SELLERS_CLEAN_RECORDS AS
    SELECT R.*
    FROM STG_SELLERS_DEDUPLICATED R
    WHERE NOT EXISTS (
        SELECT 1
        FROM STG_SELLERS_REJECTED_ROWS X
        WHERE R.SELLER_ID = X.SELLER_ID
    );

    -- G. MERGE SOURCE: EXPIRE + INSERT
    CREATE OR REPLACE TEMP TABLE STG_SELLERS_MERGE_SOURCE AS

    -- EXPIRE EXISTING VERSION WHEN HASH CHANGES
    SELECT
        C.*,
        'EXPIRE' AS ACTION
    FROM STG_SELLERS_CLEAN_RECORDS C
    INNER JOIN STG_SELLERS_TARGET_HASHING T
        ON C.SELLER_ID = T.SELLER_ID
    WHERE C.HASH_KEY_RAW <> T.HASH_KEY_TARGET

    UNION ALL

    -- INSERT NEW OR CHANGED VERSION
    SELECT
        C.*,
        'INSERT' AS ACTION
    FROM STG_SELLERS_CLEAN_RECORDS C
    WHERE NOT EXISTS (
        SELECT 1
        FROM STG_SELLERS_TARGET_HASHING T
        WHERE C.SELLER_ID = T.SELLER_ID
          AND C.HASH_KEY_RAW = T.HASH_KEY_TARGET
    );

    -- counts for the log
    SELECT COUNT(*) INTO :v_received FROM STG_SELLERS_RAW_HASHING;
    SELECT COUNT(*) INTO :v_rejected FROM STG_SELLERS_REJECTED_ROWS;
    SELECT COUNT(*) INTO :v_inserted FROM STG_SELLERS_MERGE_SOURCE WHERE ACTION = 'INSERT';

    -- ---------------------------------------------
    -- All-or-nothing: reject log + MERGE + watermark
    -- ---------------------------------------------
    BEGIN TRANSACTION;

    -- E. LOG REJECTED RECORDS
    INSERT INTO ERROR.REJECTED_RECORDS (
        SOURCE_TABLE,
        BUSINESS_KEY,
        REJECT_REASON,
        RAW_RECORD,
        REJECTED_AT
    )
    SELECT
        'RAW_SELLERS',
        SELLER_ID,
        REJECT_REASON,
        DATA,
        CURRENT_TIMESTAMP()
    FROM STG_SELLERS_REJECTED_ROWS;

    -- I. SCD TYPE 2 MERGE
    MERGE INTO TRANSFORMED_DATA.SELLERS T
    USING STG_SELLERS_MERGE_SOURCE S

    ON  T.SELLER_ID = S.SELLER_ID
    AND T._ENDED_AT IS NULL
    AND S.ACTION = 'EXPIRE'

    WHEN MATCHED THEN
        UPDATE SET
            T._ENDED_AT = CURRENT_TIMESTAMP()

    WHEN NOT MATCHED
         AND S.ACTION = 'INSERT' THEN
        INSERT (
            SELLER_ID,
            SELLER_ZIP_CODE_PREFIX,
            SELLER_CITY,
            SELLER_STATE,
            SOURCE_FILE,
            _FILE_ROW_NUMBER,
            _BRONZE_LOADED_AT,
            _CREATED_AT,
            _ENDED_AT
        )
        VALUES (
            S.SELLER_ID,
            S.SELLER_ZIP_CODE_PREFIX,
            S.SELLER_CITY,
            S.SELLER_STATE,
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
            'SELLERS' AS TABLE_NAME,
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
    DROP TABLE IF EXISTS STG_SELLERS_RAW_HASHING;

    DROP TABLE IF EXISTS STG_SELLERS_TARGET_HASHING;

    DROP TABLE IF EXISTS STG_SELLERS_DEDUPLICATED;

    DROP TABLE IF EXISTS STG_SELLERS_REJECTED_ROWS;

    DROP TABLE IF EXISTS STG_SELLERS_CLEAN_RECORDS;

    DROP TABLE IF EXISTS STG_SELLERS_MERGE_SOURCE;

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