-- =====================================================
-- 07_sp_validate_pipeline.sql
-- SP_VALIDATE_PIPELINE: runs every active check in CONTROL.DQ_CHECK and
--   * writes one row per check to CONTROL.DQ_CHECK_RESULT
--   * writes one row to CONTROL.ETL_BATCH_LOG (pipeline name VALIDATE)
--   * RAISES AN ERROR if any ERROR-severity check finds bad rows, or if a check could not run.
--     The error is what makes the pipeline run, and the scheduled task, show as FAILED.
-- WARN-severity failures are recorded but do not fail the run.
-- Run as SYSADMIN, after 06_dq_checks_setup.sql.
-- =====================================================
USE ROLE SYSADMIN;
USE WAREHOUSE ECOM_DEV;
USE DATABASE ECOM_DWH_DEV;
USE SCHEMA CONTROL;

CREATE OR REPLACE PROCEDURE CONTROL.SP_VALIDATE_PIPELINE()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    validation_failed EXCEPTION (-20001, 'Data validation failed. Details: SELECT * FROM CONTROL.DQ_CHECK_RESULT ORDER BY RESULT_ID DESC');

    c_checks   CURSOR FOR SELECT CHECK_NAME, SEVERITY, SQL_TEXT
                          FROM CONTROL.DQ_CHECK WHERE IS_ACTIVE ORDER BY CHECK_ID;

    v_batch_id NUMBER;
    v_sql      VARCHAR;
    v_check_name VARCHAR;
    v_severity   VARCHAR;
    v_total    NUMBER DEFAULT 0;
    v_blocking NUMBER DEFAULT 0;     -- ERROR checks that failed + checks that could not run
    v_warn     NUMBER DEFAULT 0;     -- WARN checks that failed
    v_msg      VARCHAR DEFAULT '';
BEGIN
    -- open a log row
    INSERT INTO CONTROL.ETL_BATCH_LOG (PIPELINE_NAME, STATUS) VALUES ('VALIDATE', 'RUNNING');
    SELECT MAX(BATCH_ID) INTO :v_batch_id
    FROM CONTROL.ETL_BATCH_LOG WHERE PIPELINE_NAME = 'VALIDATE' AND STATUS = 'RUNNING';

    -- run every check: each one inserts its own result row
    FOR rec IN c_checks DO
        v_total := v_total + 1;
        v_check_name := rec.CHECK_NAME;
        v_severity   := rec.SEVERITY;
        v_sql := 'INSERT INTO CONTROL.DQ_CHECK_RESULT (BATCH_ID, CHECK_NAME, SEVERITY, FAILED_ROWS) '
              || 'SELECT ' || v_batch_id || ', ''' || rec.CHECK_NAME || ''', ''' || rec.SEVERITY || ''', '
              || '(' || rec.SQL_TEXT || ')';
        BEGIN
            EXECUTE IMMEDIATE :v_sql;
        EXCEPTION
            WHEN OTHER THEN
                -- a check that cannot run must never pass silently
                INSERT INTO CONTROL.DQ_CHECK_RESULT (BATCH_ID, CHECK_NAME, SEVERITY, STATUS, ERROR_MESSAGE)
                VALUES (:v_batch_id, :v_check_name, :v_severity, 'ERROR', :SQLERRM);
        END;
    END FOR;

    -- PASS / FAIL for every check that ran
    UPDATE CONTROL.DQ_CHECK_RESULT
    SET STATUS = IFF(FAILED_ROWS = 0, 'PASS', 'FAIL')
    WHERE BATCH_ID = :v_batch_id AND STATUS IS NULL;

    -- tally
    SELECT COUNT_IF(STATUS = 'ERROR' OR (STATUS = 'FAIL' AND SEVERITY = 'ERROR')),
           COUNT_IF(STATUS = 'FAIL' AND SEVERITY = 'WARN')
    INTO :v_blocking, :v_warn
    FROM CONTROL.DQ_CHECK_RESULT WHERE BATCH_ID = :v_batch_id;

    IF (v_blocking > 0) THEN
        SELECT LISTAGG(CHECK_NAME || '=' || COALESCE(FAILED_ROWS::VARCHAR, 'COULD NOT RUN'), '; ')
        INTO :v_msg
        FROM CONTROL.DQ_CHECK_RESULT
        WHERE BATCH_ID = :v_batch_id AND (STATUS = 'ERROR' OR (STATUS = 'FAIL' AND SEVERITY = 'ERROR'));
        RAISE validation_failed;
    END IF;

    -- success (warnings are written into the log row so they are visible)
    SELECT 'WARNINGS: ' || LISTAGG(CHECK_NAME || '=' || FAILED_ROWS::VARCHAR, '; ')   -- NULL when there are no warnings
    INTO :v_msg
    FROM CONTROL.DQ_CHECK_RESULT
    WHERE BATCH_ID = :v_batch_id AND STATUS = 'FAIL' AND SEVERITY = 'WARN';

    UPDATE CONTROL.ETL_BATCH_LOG
    SET END_TIME = CURRENT_TIMESTAMP(), STATUS = 'SUCCESS',
        RECORDS_RECEIVED = :v_total,            -- number of checks run
        RECORDS_REJECTED = :v_warn,             -- number of warnings
        ERROR_MESSAGE    = :v_msg
    WHERE BATCH_ID = :v_batch_id;

    RETURN 'VALIDATION PASSED checks=' || v_total || ' warnings=' || v_warn;

EXCEPTION
    WHEN validation_failed THEN
        UPDATE CONTROL.ETL_BATCH_LOG
        SET END_TIME = CURRENT_TIMESTAMP(), STATUS = 'FAILED',
            RECORDS_RECEIVED = :v_total, RECORDS_REJECTED = :v_blocking + :v_warn,
            ERROR_MESSAGE = :v_msg
        WHERE BATCH_ID = :v_batch_id;
        RAISE;
    WHEN OTHER THEN
        UPDATE CONTROL.ETL_BATCH_LOG
        SET END_TIME = CURRENT_TIMESTAMP(), STATUS = 'FAILED', ERROR_MESSAGE = :SQLERRM
        WHERE BATCH_ID = :v_batch_id;
        RAISE;
END;
$$;