-- =====================================================
-- 02_task_run_pipeline.sql
-- Scheduled refresh: runs CONTROL.SP_RUN_PIPELINE()
--   (ingest new files into RAW_DATA, then incremental SCD2 load into TRANSFORMED_DATA)
-- Reporting views are standard views, so they need no refresh step.
-- Prerequisite: the CREATE TASK / EXECUTE TASK grants in 00 Setup/02_roles_setup.sql must be run first.
-- The task is created SUSPENDED and does nothing until you RESUME it (step 3).
-- =====================================================

-- -----------------------------------------------------
-- 1. CREATE THE TASK
-- -----------------------------------------------------
USE ROLE SYSADMIN;
USE WAREHOUSE ECOM_DEV;
USE DATABASE ECOM_DWH_DEV;
USE SCHEMA CONTROL;

CREATE OR REPLACE TASK CONTROL.T_RUN_PIPELINE
    WAREHOUSE = ECOM_DEV
    -- Daily at 02:00 India time. Other examples:
    --   every 6 hours : 'USING CRON 0 */6 * * * Asia/Kolkata'
    --   every hour    : 'USING CRON 0 * * * * Asia/Kolkata'
    --   fixed interval: '60 MINUTE'
    SCHEDULE = 'USING CRON 10 22 * * * Asia/Kolkata'
    ALLOW_OVERLAPPING_EXECUTION = FALSE        -- never start a run while the previous one is still going
    SUSPEND_TASK_AFTER_NUM_FAILURES = 3        -- stop the schedule after 3 failed runs in a row
    USER_TASK_TIMEOUT_MS = 3600000             -- kill a run that takes longer than 1 hour
    COMMENT = 'Scheduled refresh: new files -> RAW_DATA -> incremental SCD2 -> TRANSFORMED_DATA'
AS
    CALL CONTROL.SP_RUN_PIPELINE();

-- -----------------------------------------------------
-- 2. TEST FIRST: run it once by hand, then check
-- -----------------------------------------------------
EXECUTE TASK CONTROL.T_RUN_PIPELINE;

-- wait a moment, then:
SELECT NAME, STATE, SCHEDULED_TIME, COMPLETED_TIME, ERROR_MESSAGE
FROM TABLE(ECOM_DWH_DEV.INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'T_RUN_PIPELINE'))
ORDER BY SCHEDULED_TIME DESC
LIMIT 10;

-- what each procedure did
SELECT BATCH_ID, PIPELINE_NAME, START_TIME, END_TIME, STATUS,
       RECORDS_RECEIVED, RECORDS_INSERTED, RECORDS_REJECTED, ERROR_MESSAGE
FROM CONTROL.ETL_BATCH_LOG
ORDER BY BATCH_ID DESC
LIMIT 20;

-- -----------------------------------------------------
-- 3. TURN THE SCHEDULE ON (only after the manual run above shows SUCCEEDED)
-- -----------------------------------------------------
ALTER TASK CONTROL.T_RUN_PIPELINE RESUME;

-- -----------------------------------------------------
-- 4. HANDY COMMANDS
-- -----------------------------------------------------
-- Pause the schedule (also do this when you are not using the project: every run starts the warehouse):
--   ALTER TASK CONTROL.T_RUN_PIPELINE SUSPEND;
-- Change the schedule (suspend first, then resume):
--   ALTER TASK CONTROL.T_RUN_PIPELINE SUSPEND;
--   ALTER TASK CONTROL.T_RUN_PIPELINE SET SCHEDULE = 'USING CRON 0 */6 * * * Asia/Kolkata';
--   ALTER TASK CONTROL.T_RUN_PIPELINE RESUME;
-- See the task and its state:
--   SHOW TASKS LIKE 'T_RUN_PIPELINE' IN SCHEMA CONTROL;
-- Remove it:
--   DROP TASK IF EXISTS CONTROL.T_RUN_PIPELINE;

select * from control.etl_batch_log;