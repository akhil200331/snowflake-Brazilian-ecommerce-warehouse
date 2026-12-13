-- =====================================================
-- SP_LOAD_ORDERS
-- SCD Type 2 load: RAW_DATA.RAW_ORDERS -> TRANSFORMED_DATA.ORDERS
-- Incremental: reads only Bronze rows with _LOADED_AT in (watermark, max]
-- All-or-nothing: reject log + MERGE + watermark move in one transaction
-- Generated from 03_orders.sql
-- =====================================================
USE ROLE SYSADMIN;
USE WAREHOUSE ECOM_DEV;
USE DATABASE ECOM_DWH_DEV;
USE SCHEMA TRANSFORMED_DATA;

CREATE OR REPLACE PROCEDURE TRANSFORMED_DATA.SP_LOAD_ORDERS()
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
    INSERT INTO CONTROL.ETL_BATCH_LOG (PIPELINE_NAME, STATUS) VALUES ('LOAD_ORDERS', 'RUNNING');
    SELECT MAX(BATCH_ID) INTO :v_batch_id
    FROM CONTROL.ETL_BATCH_LOG WHERE PIPELINE_NAME = 'LOAD_ORDERS' AND STATUS = 'RUNNING';

    -- incremental window
    -- Transformation watermark
    SELECT COALESCE(
        MAX(LAST_LOADED_AT),
        '1900-01-01 00:00:00'::TIMESTAMP_LTZ
    )
    INTO :wm_from
    FROM CONTROL.ETL_WATERMARK
    WHERE TABLE_NAME = 'ORDERS';

    -- Latest available Bronze timestamp
    SELECT MAX(_LOADED_AT)
    INTO :wm_to
    FROM RAW_DATA.RAW_ORDERS;

    -- ---------------------------------------------
    -- Staging (temp tables, DDL: must stay outside the transaction)
    -- ---------------------------------------------
    -- =====================================================
    -- 1. ORDERS
    -- SCD TYPE 2 IMPLEMENTATION
    -- =====================================================


    -- A. PREPARE SOURCE DATA AND GENERATE HASH

    CREATE OR REPLACE TEMP TABLE STG_ORDERS_RAW_HASHING AS

    SELECT
        ORDER_ID,
        CUSTOMER_ID,
        ORDER_STATUS,
        try_to_timestamp_ntz(ORDER_PURCHASE_TIMESTAMP,'YYYY-MM-DD HH24:MI:SS') as ORDER_PURCHASE_TIMESTAMP,
        try_to_timestamp_ntz(ORDER_APPROVED_AT,'YYYY-MM-DD HH24:MI:SS') as ORDER_APPROVED_AT,
        try_to_timestamp_ntz(ORDER_DELIVERED_CARRIER_DATE,'YYYY-MM-DD HH24:MI:SS') as ORDER_DELIVERED_CARRIER_DATE,
        try_to_timestamp_ntz(ORDER_DELIVERED_CUSTOMER_DATE,'YYYY-MM-DD HH24:MI:SS') as ORDER_DELIVERED_CUSTOMER_DATE,
        try_to_timestamp_ntz(ORDER_ESTIMATED_DELIVERY_DATE,'YYYY-MM-DD HH24:MI:SS') as ORDER_ESTIMATED_DELIVERY_DATE,
        _SOURCE_FILE,
        _FILE_ROW_NUMBER,
        _FILE_LAST_MODIFIED,
        _LOADED_AT,

        SHA2(
            TO_JSON(ARRAY_CONSTRUCT(
                ORDER_ID,
                CUSTOMER_ID,
                ORDER_STATUS,
                try_to_timestamp_ntz(ORDER_PURCHASE_TIMESTAMP,'YYYY-MM-DD HH24:MI:SS'),
                try_to_timestamp_ntz(ORDER_APPROVED_AT,'YYYY-MM-DD HH24:MI:SS'),
                try_to_timestamp_ntz(ORDER_DELIVERED_CARRIER_DATE,'YYYY-MM-DD HH24:MI:SS'),
                try_to_timestamp_ntz(ORDER_DELIVERED_CUSTOMER_DATE,'YYYY-MM-DD HH24:MI:SS'),
                try_to_timestamp_ntz(ORDER_ESTIMATED_DELIVERY_DATE,'YYYY-MM-DD HH24:MI:SS')
            )),
            256
        ) AS HASH_KEY_RAW,

        TO_JSON(ARRAY_CONSTRUCT(
            ORDER_ID,
            CUSTOMER_ID,
            ORDER_STATUS,
            ORDER_PURCHASE_TIMESTAMP,
            ORDER_APPROVED_AT,
            ORDER_DELIVERED_CARRIER_DATE,
            ORDER_DELIVERED_CUSTOMER_DATE,
            ORDER_ESTIMATED_DELIVERY_DATE
        )) AS DATA

    FROM RAW_DATA.RAW_ORDERS
    WHERE _LOADED_AT > :wm_from AND _LOADED_AT <= :wm_to
    -- keep only the NEWEST incoming version per order BEFORE comparing with the target
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY ORDER_ID
        ORDER BY _LOADED_AT DESC, _FILE_LAST_MODIFIED DESC, _SOURCE_FILE DESC, _FILE_ROW_NUMBER DESC
    ) = 1;

    -- B. CREATE TARGET HASHING TEMP TABLE

    CREATE OR REPLACE TEMP TABLE STG_ORDERS_TARGET_HASHING AS

    SELECT
        ORDER_ID,
        CUSTOMER_ID,
        _ENDED_AT,

        SHA2(
            TO_JSON(ARRAY_CONSTRUCT(
                ORDER_ID,
                CUSTOMER_ID,
                ORDER_STATUS,
                ORDER_PURCHASE_TIMESTAMP,
                ORDER_APPROVED_AT,
                ORDER_DELIVERED_CARRIER_DATE,
                ORDER_DELIVERED_CUSTOMER_DATE,
                ORDER_ESTIMATED_DELIVERY_DATE
            )),
            256
        ) AS HASH_KEY_TARGET

    FROM TRANSFORMED_DATA.ORDERS
    WHERE _ENDED_AT IS NULL;

    -- C. FIND REJECTED ROWS
    CREATE OR REPLACE TEMP TABLE STG_ORDERS_REJECTED_ROWS AS

    SELECT
        SR.*,
        'Duplicate record found - already exists in active target'
            AS REJECT_REASON

    FROM STG_ORDERS_RAW_HASHING SR

    WHERE EXISTS (
        SELECT 1
        FROM STG_ORDERS_TARGET_HASHING ST
        WHERE ST.ORDER_ID = SR.ORDER_ID
          AND ST.HASH_KEY_TARGET = SR.HASH_KEY_RAW
          AND ST._ENDED_AT IS NULL
    );

    -- E. PREPARE CLEAN RECORDS
    -- Remove rejected rows and deduplicate incoming ORDER_ID

    CREATE OR REPLACE TEMP TABLE STG_ORDERS_CLEAN_RECORDS AS

    SELECT SR.*

    FROM STG_ORDERS_RAW_HASHING SR

    WHERE NOT EXISTS (
        SELECT 1
        FROM STG_ORDERS_REJECTED_ROWS RR
        WHERE RR.ORDER_ID = SR.ORDER_ID
          AND RR.HASH_KEY_RAW = SR.HASH_KEY_RAW
    );

    -- F. PREPARE MERGE SOURCE
    -- EXPIRE: Existing ORDER_ID with changed attributes
    -- INSERT: New ORDER_ID or changed order

    CREATE OR REPLACE TEMP TABLE STG_ORDERS_MERGE_SOURCE AS

    -- 1. EXPIRE OLD ACTIVE VERSION

    SELECT
        S.*,
        'EXPIRE' AS ACTION

    FROM STG_ORDERS_CLEAN_RECORDS S

    INNER JOIN STG_ORDERS_TARGET_HASHING T
        ON T.ORDER_ID = S.ORDER_ID
       AND T._ENDED_AT IS NULL

    WHERE T.HASH_KEY_TARGET <> S.HASH_KEY_RAW


    UNION ALL


    -- 2. INSERT NEW OR CHANGED VERSION

    SELECT
        S.*,
        'INSERT' AS ACTION

    FROM STG_ORDERS_CLEAN_RECORDS S

    WHERE NOT EXISTS (
        SELECT 1
        FROM STG_ORDERS_TARGET_HASHING T
        WHERE T.ORDER_ID = S.ORDER_ID
          AND T._ENDED_AT IS NULL
          AND T.HASH_KEY_TARGET = S.HASH_KEY_RAW
    );

    -- counts for the log
    SELECT COUNT(*) INTO :v_received FROM STG_ORDERS_RAW_HASHING;
    SELECT COUNT(*) INTO :v_rejected FROM STG_ORDERS_REJECTED_ROWS;
    SELECT COUNT(*) INTO :v_inserted FROM STG_ORDERS_MERGE_SOURCE WHERE ACTION = 'INSERT';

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
        'ORDERS',
        ORDER_ID,
        REJECT_REASON,
        PARSE_JSON(DATA)

    FROM STG_ORDERS_REJECTED_ROWS;

    -- H. SCD TYPE 2 MERGE

    MERGE INTO TRANSFORMED_DATA.ORDERS T

    USING STG_ORDERS_MERGE_SOURCE S

    ON T.ORDER_ID = S.ORDER_ID

    AND T._ENDED_AT IS NULL

    AND S.ACTION = 'EXPIRE'


    -- EXPIRE EXISTING RECORD

    WHEN MATCHED THEN

    UPDATE SET
        T._ENDED_AT = CURRENT_TIMESTAMP()


    -- INSERT NEW OR CHANGED RECORD

    WHEN NOT MATCHED AND S.ACTION = 'INSERT' THEN

    INSERT
    (
        ORDER_ID,
        CUSTOMER_ID,
        ORDER_STATUS,
        ORDER_PURCHASE_TIMESTAMP,
        ORDER_APPROVED_AT,
        ORDER_DELIVERED_CARRIER_DATE,
        ORDER_DELIVERED_CUSTOMER_DATE,
        ORDER_ESTIMATED_DELIVERY_DATE,
        SOURCE_FILE,
        _FILE_ROW_NUMBER,
        _BRONZE_LOADED_AT,
        _CREATED_AT,
        _ENDED_AT
    )

    VALUES
    (
        S.ORDER_ID,
        S.CUSTOMER_ID,
        S.ORDER_STATUS,
        S.ORDER_PURCHASE_TIMESTAMP,
        S.ORDER_APPROVED_AT,
        S.ORDER_DELIVERED_CARRIER_DATE,
        S.ORDER_DELIVERED_CUSTOMER_DATE,
        S.ORDER_ESTIMATED_DELIVERY_DATE,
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
            'ORDERS' AS TABLE_NAME,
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
    -- I. DROP TEMPORARY STAGING TABLES

    DROP TABLE IF EXISTS STG_ORDERS_RAW_HASHING;

    DROP TABLE IF EXISTS STG_ORDERS_TARGET_HASHING;

    DROP TABLE IF EXISTS STG_ORDERS_REJECTED_ROWS;

    DROP TABLE IF EXISTS STG_ORDERS_CLEAN_RECORDS;

    DROP TABLE IF EXISTS STG_ORDERS_MERGE_SOURCE;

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