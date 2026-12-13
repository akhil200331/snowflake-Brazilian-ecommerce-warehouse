-- =====================================================
-- SP_LOAD_CUSTOMERS
-- SCD Type 2 load: RAW_DATA.RAW_CUSTOMERS -> TRANSFORMED_DATA.CUSTOMERS
-- Incremental: reads only Bronze rows with _LOADED_AT in (watermark, max]
-- All-or-nothing: reject log + MERGE + watermark move in one transaction
-- Generated from 02_customers.sql
-- =====================================================
USE ROLE SYSADMIN;
USE WAREHOUSE ECOM_DEV;
USE DATABASE ECOM_DWH_DEV;
USE SCHEMA TRANSFORMED_DATA;

CREATE OR REPLACE PROCEDURE TRANSFORMED_DATA.SP_LOAD_CUSTOMERS()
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
    INSERT INTO CONTROL.ETL_BATCH_LOG (PIPELINE_NAME, STATUS) VALUES ('LOAD_CUSTOMERS', 'RUNNING');
    SELECT MAX(BATCH_ID) INTO :v_batch_id
    FROM CONTROL.ETL_BATCH_LOG WHERE PIPELINE_NAME = 'LOAD_CUSTOMERS' AND STATUS = 'RUNNING';

    -- incremental window
    -- Transformation watermark
    SELECT COALESCE(
        MAX(LAST_LOADED_AT),
        '1900-01-01 00:00:00'::TIMESTAMP_LTZ
    )
    INTO :wm_from
    FROM CONTROL.ETL_WATERMARK
    WHERE TABLE_NAME = 'CUSTOMERS';

    -- Latest available Bronze timestamp
    SELECT MAX(_LOADED_AT)
    INTO :wm_to
    FROM RAW_DATA.RAW_CUSTOMERS;

    -- ---------------------------------------------
    -- Staging (temp tables, DDL: must stay outside the transaction)
    -- ---------------------------------------------
    -- =====================================================
    -- 2. CUSTOMERS
    -- =====================================================


    -- A. PREPARE SOURCE DATA AND GENERATE HASH

    CREATE OR REPLACE TEMP TABLE STG_CUSTOMERS_RAW_HASHING AS

    SELECT
        *,

        SHA2(
            TO_JSON(ARRAY_CONSTRUCT(
              CUSTOMER_ID,
                CUSTOMER_UNIQUE_ID,
                CUSTOMER_ZIP_CODE_PREFIX,
                CUSTOMER_CITY,
                CUSTOMER_STATE
            )),
            256
        ) AS HASH_KEY_RAW,

        TO_JSON(ARRAY_CONSTRUCT(
            CUSTOMER_ID,
            CUSTOMER_UNIQUE_ID,
            CUSTOMER_ZIP_CODE_PREFIX,
            CUSTOMER_CITY,
            CUSTOMER_STATE
        )) AS DATA

    FROM RAW_DATA.RAW_CUSTOMERS
    WHERE _LOADED_AT >  :wm_from
      AND _LOADED_AT <= :wm_to
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY CUSTOMER_ID
        ORDER BY _LOADED_AT DESC, _FILE_LAST_MODIFIED DESC, _SOURCE_FILE DESC, _FILE_ROW_NUMBER DESC
    ) = 1;

    -- B. CREATE TARGET HASHING TEMP TABLE

    CREATE OR REPLACE TEMP TABLE STG_CUSTOMERS_TARGET_HASHING AS

    SELECT
        CUSTOMER_ID,
        _ENDED_AT,

        SHA2(
            TO_JSON(ARRAY_CONSTRUCT(
              CUSTOMER_ID,
                CUSTOMER_UNIQUE_ID,
                ZIP_CODE_PREFIX,
                CITY,
                STATE
            )),
            256
        ) AS HASH_KEY_TARGET

    FROM TRANSFORMED_DATA.CUSTOMERS
    WHERE _ended_at IS NULL;

    -- C. FIND REJECTED ROWS

    CREATE OR REPLACE TEMP TABLE STG_CUSTOMERS_REJECTED_ROWS AS

    SELECT SR.*

    FROM STG_CUSTOMERS_RAW_HASHING SR

    WHERE EXISTS (
        SELECT 1
        FROM STG_CUSTOMERS_TARGET_HASHING ST
        WHERE ST.HASH_KEY_TARGET = SR.HASH_KEY_RAW
          AND ST._ENDED_AT IS NULL
    );

    -- E. PREPARE CLEAN RECORDS

    CREATE OR REPLACE TEMP TABLE STG_CUSTOMERS_CLEAN_RECORDS AS

    SELECT SR.*

    FROM STG_CUSTOMERS_RAW_HASHING SR

    WHERE NOT EXISTS (
        SELECT 1
        FROM STG_CUSTOMERS_REJECTED_ROWS RR
        WHERE RR.CUSTOMER_ID = SR.CUSTOMER_ID
          AND RR.HASH_KEY_RAW = SR.HASH_KEY_RAW
    );

    -- counts for the log
    SELECT COUNT(*) INTO :v_received FROM STG_CUSTOMERS_RAW_HASHING;
    SELECT COUNT(*) INTO :v_rejected FROM STG_CUSTOMERS_REJECTED_ROWS;
    SELECT COUNT(*) INTO :v_inserted FROM STG_CUSTOMERS_CLEAN_RECORDS;   -- no separate merge source in this table

    -- ---------------------------------------------
    -- All-or-nothing: reject log + MERGE + watermark
    -- ---------------------------------------------
    BEGIN TRANSACTION;

    -- D. INSERT REJECTED ROWS

    INSERT INTO ERROR.REJECTED_RECORDS
    (
        SOURCE_TABLE,
        BUSINESS_KEY,
        REJECT_REASON,
        RAW_RECORD
    )

    SELECT
        'CUSTOMERS',
        CUSTOMER_ID,
        'Duplicate customer record found',
        PARSE_JSON(DATA)

    FROM STG_CUSTOMERS_REJECTED_ROWS;

    -- F. SCD TYPE 2 USING MERGE INTO

    MERGE INTO TRANSFORMED_DATA.CUSTOMERS T

    USING (

        -- 1. EXISTING CUSTOMER: EXPIRE OLD RECORD

        SELECT
            CUSTOMER_ID,
            CUSTOMER_UNIQUE_ID,
            CUSTOMER_ZIP_CODE_PREFIX,
            CUSTOMER_CITY,
            CUSTOMER_STATE,
            _SOURCE_FILE,
            _FILE_ROW_NUMBER,
            _LOADED_AT,
            HASH_KEY_RAW,
            'EXPIRE' AS ACTION

        FROM STG_CUSTOMERS_CLEAN_RECORDS S

        WHERE EXISTS (
            SELECT 1
            FROM TRANSFORMED_DATA.CUSTOMERS T
            WHERE T.CUSTOMER_ID = S.CUSTOMER_ID
              AND T._ENDED_AT IS NULL
        )

        UNION ALL

        -- 2. INSERT NEW VERSION FOR EXISTING CUSTOMER

        SELECT
            CUSTOMER_ID,
            CUSTOMER_UNIQUE_ID,
            CUSTOMER_ZIP_CODE_PREFIX,
            CUSTOMER_CITY,
            CUSTOMER_STATE,
            _SOURCE_FILE,
            _FILE_ROW_NUMBER,
            _LOADED_AT,
            HASH_KEY_RAW,
            'INSERT' AS ACTION

        FROM STG_CUSTOMERS_CLEAN_RECORDS

    ) S

    ON T.CUSTOMER_ID = S.CUSTOMER_ID

    AND T._ENDED_AT IS NULL

    AND S.ACTION = 'EXPIRE'


    WHEN MATCHED THEN

    UPDATE SET
        T._ENDED_AT = CURRENT_TIMESTAMP()


    WHEN NOT MATCHED AND S.ACTION='INSERT' THEN

    INSERT
    (
        CUSTOMER_ID,
        CUSTOMER_UNIQUE_ID,
        ZIP_CODE_PREFIX,
        CITY,
        STATE,
        SOURCE_FILE,
        _FILE_ROW_NUMBER,
        _BRONZE_LOADED_AT,
        _CREATED_AT,
        _ENDED_AT
    )

    VALUES
    (
        S.CUSTOMER_ID,
        S.CUSTOMER_UNIQUE_ID,
        S.CUSTOMER_ZIP_CODE_PREFIX,
        S.CUSTOMER_CITY,
        S.CUSTOMER_STATE,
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
            'CUSTOMERS' AS TABLE_NAME,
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
    -- =====================================================
    -- G. DROP TEMPORARY STAGING TABLES
    -- =====================================================

    DROP TABLE IF EXISTS STG_CUSTOMERS_RAW_HASHING;

    DROP TABLE IF EXISTS STG_CUSTOMERS_TARGET_HASHING;

    DROP TABLE IF EXISTS STG_CUSTOMERS_REJECTED_ROWS;

    DROP TABLE IF EXISTS STG_CUSTOMERS_CLEAN_RECORDS;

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