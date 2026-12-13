-- =====================================================
-- SP_LOAD_ORDER_REVIEWS
-- SCD Type 2 load: RAW_DATA.RAW_ORDER_REVIEWS -> TRANSFORMED_DATA.ORDER_REVIEWS
-- Incremental: reads only Bronze rows with _LOADED_AT in (watermark, max]
-- All-or-nothing: reject log + MERGE + watermark move in one transaction
-- Generated from 04_order_reviews.sql
-- =====================================================
USE ROLE SYSADMIN;
USE WAREHOUSE ECOM_DEV;
USE DATABASE ECOM_DWH_DEV;
USE SCHEMA TRANSFORMED_DATA;

CREATE OR REPLACE PROCEDURE TRANSFORMED_DATA.SP_LOAD_ORDER_REVIEWS()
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
    INSERT INTO CONTROL.ETL_BATCH_LOG (PIPELINE_NAME, STATUS) VALUES ('LOAD_ORDER_REVIEWS', 'RUNNING');
    SELECT MAX(BATCH_ID) INTO :v_batch_id
    FROM CONTROL.ETL_BATCH_LOG WHERE PIPELINE_NAME = 'LOAD_ORDER_REVIEWS' AND STATUS = 'RUNNING';

    -- incremental window
    -- Transformation watermark
    SELECT COALESCE(
        MAX(LAST_LOADED_AT),
        '1900-01-01 00:00:00'::TIMESTAMP_LTZ
    )
    INTO :wm_from
    FROM CONTROL.ETL_WATERMARK
    WHERE TABLE_NAME = 'ORDER_REVIEWS';

    -- Latest available Bronze timestamp
    SELECT MAX(_LOADED_AT)
    INTO :wm_to
    FROM RAW_DATA.RAW_ORDER_REVIEWS;

    -- ---------------------------------------------
    -- Staging (temp tables, DDL: must stay outside the transaction)
    -- ---------------------------------------------
    -- =====================================================
    -- 4. ORDER_REVIEWS
    -- SCD TYPE 2 IMPLEMENTATION
    -- =====================================================


    -- A. PREPARE SOURCE DATA AND GENERATE HASH

    CREATE OR REPLACE TEMP TABLE STG_ORDER_REVIEWS_RAW_HASHING AS

    SELECT
        REVIEW_ID,
        ORDER_ID,
        try_to_decimal(REVIEW_SCORE,5,1) as REVIEW_SCORE,
        REVIEW_COMMENT_TITLE,
        REVIEW_COMMENT_MESSAGE,
        try_to_timestamp_ntz(REVIEW_CREATION_DATE,'YYYY-MM-DD HH24:MI:SS') as REVIEW_CREATION_DATE,
        try_to_timestamp_ntz(REVIEW_ANSWER_TIMESTAMP,'YYYY-MM-DD HH24:MI:SS') as REVIEW_ANSWER_TIMESTAMP,
        _SOURCE_FILE,
        _FILE_ROW_NUMBER,
        _FILE_LAST_MODIFIED,
        _LOADED_AT,

        SHA2(
            TO_JSON(ARRAY_CONSTRUCT(
                REVIEW_ID,
                ORDER_ID,
                try_to_decimal(REVIEW_SCORE,5,1),
                REVIEW_COMMENT_TITLE,
                REVIEW_COMMENT_MESSAGE,
                try_to_timestamp_ntz(REVIEW_CREATION_DATE,'YYYY-MM-DD HH24:MI:SS'),
                try_to_timestamp_ntz(REVIEW_ANSWER_TIMESTAMP,'YYYY-MM-DD HH24:MI:SS')
            )),
            256
        ) AS HASH_KEY_RAW,

        TO_JSON(ARRAY_CONSTRUCT(
            REVIEW_ID,
            ORDER_ID,
            REVIEW_SCORE,
            REVIEW_COMMENT_TITLE,
            REVIEW_COMMENT_MESSAGE,
            REVIEW_CREATION_DATE,
            REVIEW_ANSWER_TIMESTAMP
        )) AS DATA

    FROM RAW_DATA.RAW_ORDER_REVIEWS
    WHERE _LOADED_AT > :wm_from AND _LOADED_AT <= :wm_to;

    -- B. CREATE TARGET HASHING TEMP TABLE

    CREATE OR REPLACE TEMP TABLE STG_ORDER_REVIEWS_TARGET_HASHING AS

    SELECT
        REVIEW_ID,
        ORDER_ID,
        _ENDED_AT,

        SHA2(
            TO_JSON(ARRAY_CONSTRUCT(
                REVIEW_ID,
                ORDER_ID,
                REVIEW_SCORE,
                REVIEW_COMMENT_TITLE,
                REVIEW_COMMENT_MESSAGE,
                REVIEW_CREATION_DATE,
                REVIEW_ANSWER_TIMESTAMP
            )),
            256
        ) AS HASH_KEY_TARGET

    FROM TRANSFORMED_DATA.ORDER_REVIEWS
    WHERE _ENDED_AT IS NULL;

    -- C. DEDUPLICATE RAW RECORDS

    CREATE OR REPLACE TEMP TABLE STG_ORDER_REVIEWS_DEDUPLICATED AS

    SELECT *

    FROM STG_ORDER_REVIEWS_RAW_HASHING

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY REVIEW_ID, ORDER_ID
        ORDER BY
            _LOADED_AT DESC,
            _FILE_ROW_NUMBER DESC
    ) = 1;

    -- D. FIND REJECTED ROWS
    -- Unchanged records already present in active target

    CREATE OR REPLACE TEMP TABLE STG_ORDER_REVIEWS_REJECTED_ROWS AS

    SELECT
        SR.*,
        'Duplicate record found - already exists in active target'
            AS REJECT_REASON

    FROM STG_ORDER_REVIEWS_DEDUPLICATED SR

    WHERE EXISTS (
        SELECT 1
        FROM STG_ORDER_REVIEWS_TARGET_HASHING ST
        WHERE ST.REVIEW_ID = SR.REVIEW_ID
          AND ST.ORDER_ID = SR.ORDER_ID
          AND ST.HASH_KEY_TARGET = SR.HASH_KEY_RAW
          AND ST._ENDED_AT IS NULL
    );

    -- F. PREPARE CLEAN RECORDS

    CREATE OR REPLACE TEMP TABLE STG_ORDER_REVIEWS_CLEAN_RECORDS AS

    SELECT SR.*

    FROM STG_ORDER_REVIEWS_DEDUPLICATED SR

    WHERE NOT EXISTS (
        SELECT 1
        FROM STG_ORDER_REVIEWS_REJECTED_ROWS RR
        WHERE RR.REVIEW_ID = SR.REVIEW_ID
          AND RR.ORDER_ID = SR.ORDER_ID
    );

    -- G. PREPARE MERGE SOURCE
    -- EXPIRE: Existing review with changed attributes
    -- INSERT: New review or changed review

    CREATE OR REPLACE TEMP TABLE STG_ORDER_REVIEWS_MERGE_SOURCE AS

    -- 1. EXPIRE OLD ACTIVE VERSION

    SELECT
        S.*,
        'EXPIRE' AS ACTION

    FROM STG_ORDER_REVIEWS_CLEAN_RECORDS S

    INNER JOIN STG_ORDER_REVIEWS_TARGET_HASHING T
        ON T.REVIEW_ID = S.REVIEW_ID
       AND T.ORDER_ID = S.ORDER_ID
       AND T._ENDED_AT IS NULL

    WHERE T.HASH_KEY_TARGET <> S.HASH_KEY_RAW


    UNION ALL


    -- 2. INSERT NEW OR CHANGED VERSION

    SELECT
        S.*,
        'INSERT' AS ACTION

    FROM STG_ORDER_REVIEWS_CLEAN_RECORDS S

    WHERE NOT EXISTS (
        SELECT 1
        FROM STG_ORDER_REVIEWS_TARGET_HASHING T
        WHERE T.REVIEW_ID = S.REVIEW_ID
          AND T.ORDER_ID = S.ORDER_ID
          AND T._ENDED_AT IS NULL
          AND T.HASH_KEY_TARGET = S.HASH_KEY_RAW
    );

    -- counts for the log
    SELECT COUNT(*) INTO :v_received FROM STG_ORDER_REVIEWS_RAW_HASHING;
    SELECT COUNT(*) INTO :v_rejected FROM STG_ORDER_REVIEWS_REJECTED_ROWS;
    SELECT COUNT(*) INTO :v_inserted FROM STG_ORDER_REVIEWS_MERGE_SOURCE WHERE ACTION = 'INSERT';

    -- ---------------------------------------------
    -- All-or-nothing: reject log + MERGE + watermark
    -- ---------------------------------------------
    BEGIN TRANSACTION;

    -- E. INSERT REJECTED ROWS

    INSERT INTO ERROR.REJECTED_RECORDS
    (
        SOURCE_TABLE,
        BUSINESS_KEY,
        REJECT_REASON,
        RAW_RECORD
    )

    SELECT
        'ORDER_REVIEWS',
        REVIEW_ID || ' | ' || ORDER_ID,
        REJECT_REASON,
        PARSE_JSON(DATA)

    FROM STG_ORDER_REVIEWS_REJECTED_ROWS;

    -- I. SCD TYPE 2 MERGE

    MERGE INTO TRANSFORMED_DATA.ORDER_REVIEWS T

    USING STG_ORDER_REVIEWS_MERGE_SOURCE S

    ON  T.REVIEW_ID = S.REVIEW_ID

    AND T.ORDER_ID = S.ORDER_ID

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
        REVIEW_ID,
        ORDER_ID,
        REVIEW_SCORE,
        REVIEW_COMMENT_TITLE,
        REVIEW_COMMENT_MESSAGE,
        REVIEW_CREATION_DATE,
        REVIEW_ANSWER_TIMESTAMP,
        SOURCE_FILE,
        _FILE_ROW_NUMBER,
        _BRONZE_LOADED_AT,
        _CREATED_AT,
        _ENDED_AT
    )

    VALUES
    (
        S.REVIEW_ID,
        S.ORDER_ID,
        S.REVIEW_SCORE,
        S.REVIEW_COMMENT_TITLE,
        S.REVIEW_COMMENT_MESSAGE,
        S.REVIEW_CREATION_DATE,
        S.REVIEW_ANSWER_TIMESTAMP,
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
            'ORDER_REVIEWS' AS TABLE_NAME,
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
    -- J. DROP TEMPORARY STAGING TABLES

    DROP TABLE IF EXISTS STG_ORDER_REVIEWS_RAW_HASHING;

    DROP TABLE IF EXISTS STG_ORDER_REVIEWS_TARGET_HASHING;

    DROP TABLE IF EXISTS STG_ORDER_REVIEWS_DEDUPLICATED;

    DROP TABLE IF EXISTS STG_ORDER_REVIEWS_REJECTED_ROWS;

    DROP TABLE IF EXISTS STG_ORDER_REVIEWS_CLEAN_RECORDS;

    DROP TABLE IF EXISTS STG_ORDER_REVIEWS_MERGE_SOURCE;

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