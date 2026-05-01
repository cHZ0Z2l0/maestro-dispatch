create or replace PROCEDURE sp_aggregate_stats_and_cleanup AS
    v_start_hour TIMESTAMP;
    v_end_hour TIMESTAMP;
    v_current_hour TIMESTAMP;
    v_current_incomplete_hour TIMESTAMP;
    v_rows_deleted NUMBER := 0;
    v_delete_threshold TIMESTAMP;
    v_hours_processed NUMBER := 0;
    v_hours_to_process NUMBER := 30;
    v_pause_start_time TIMESTAMP;
    v_pause_end_time TIMESTAMP;
BEGIN
    DBMS_OUTPUT.PUT_LINE('=============================================================');
    DBMS_OUTPUT.PUT_LINE('NIGHTLY JOB: Stats Aggregation and Cleanup');
    DBMS_OUTPUT.PUT_LINE('Started: ' || TO_CHAR(SYSDATE, 'DD-MON-YYYY HH24:MI:SS'));
    DBMS_OUTPUT.PUT_LINE('=============================================================');

    -- ========================================================================
    -- STEP 1: Calculate time window
    -- ========================================================================

    -- Current incomplete hour (don't process this)
    v_current_incomplete_hour := TRUNC(SYSDATE, 'HH');

    -- Process last 30 hours, stopping 1 hour before current incomplete hour
    -- This ensures batches have fully completed before aggregation
    v_end_hour := v_current_incomplete_hour - INTERVAL '1' HOUR;  -- Exclusive end (1 hour buffer)
    v_start_hour := v_end_hour - INTERVAL '30' HOUR;

    DBMS_OUTPUT.PUT_LINE('Time window:');
    DBMS_OUTPUT.PUT_LINE('  Start (inclusive): ' || TO_CHAR(v_start_hour, 'DD-MON-YYYY HH24:MI'));
    DBMS_OUTPUT.PUT_LINE('  End (exclusive):   ' || TO_CHAR(v_end_hour, 'DD-MON-YYYY HH24:MI'));
    DBMS_OUTPUT.PUT_LINE('  Current hour (not processed): ' || TO_CHAR(v_current_incomplete_hour, 'DD-MON-YYYY HH24:MI'));
    DBMS_OUTPUT.PUT_LINE('  Hours to process: ' || v_hours_to_process);
    DBMS_OUTPUT.PUT_LINE('');
    DBMS_OUTPUT.PUT_LINE('Processing hour-by-hour (tier > tool > dispatcher per hour)...');
    DBMS_OUTPUT.PUT_LINE('');

    -- ========================================================================
    -- STEP 2: Process each hour (all 3 aggregate types per hour)
    -- ========================================================================

    v_current_hour := v_start_hour;

    WHILE v_current_hour < v_end_hour LOOP

        DBMS_OUTPUT.PUT_LINE('--- Processing Hour: ' || TO_CHAR(v_current_hour, 'DD-MON-YYYY HH24:MI') || ' ---');

        -- Aggregate tier hourly stats for this hour
        sp_aggregate_tier_hourly(v_current_hour, v_current_hour + INTERVAL '1' HOUR);

        -- Aggregate tool hourly stats for this hour
        sp_aggregate_tool_hourly(v_current_hour, v_current_hour + INTERVAL '1' HOUR);

        -- Aggregate dispatcher hourly stats for this hour
        sp_aggregate_dispatcher_hourly(v_current_hour, v_current_hour + INTERVAL '1' HOUR);

        -- Commit after this hour is complete (atomic hour completion)
        COMMIT;

        v_hours_processed := v_hours_processed + 1;
        DBMS_OUTPUT.PUT_LINE('Hour complete (' || v_hours_processed || '/' || v_hours_to_process || ')');
        DBMS_OUTPUT.PUT_LINE('');

        -- Move to next hour
        v_current_hour := v_current_hour + INTERVAL '1' HOUR;

    END LOOP;

    DBMS_OUTPUT.PUT_LINE('Aggregation complete: ' || v_hours_processed || ' hours processed');
    DBMS_OUTPUT.PUT_LINE('');

    -- ========================================================================
    -- STEP 3: Delete aggregated raw MAESTRO data (>48 hours old)
	-- Safety check: only delete if all three hourly tables have been populated
    -- Process in batches to avoid locking issues
    -- ========================================================================

    DBMS_OUTPUT.PUT_LINE('--- Cleanup: Deleting aggregated raw data ---');

    v_delete_threshold := SYSDATE - 2;  -- 48 hours ago

    DBMS_OUTPUT.PUT_LINE('Deleting raw MAESTRO data older than: ' || TO_CHAR(v_delete_threshold, 'DD-MON-YYYY HH24:MI'));
    DBMS_OUTPUT.PUT_LINE('Processing in batches of 10,000 rows with 2-second pauses...');

    v_rows_deleted := 0;
    LOOP
        -- Delete in batches of 10,000 rows
		-- Safety check: only delete if all three hourly aggregation tables
        -- confirm the record's hour has been processed
        DELETE FROM que_stats_usage qsraw
        WHERE qsraw.call_timestamp < v_delete_threshold
          AND qsraw.called_by = 'MAESTRO'
          AND qsraw.batch_id IS NOT NULL
          -- Only delete if aggregated to all three hourly tables
          AND EXISTS (
              SELECT 1 FROM que_stats_tier_hourly
              WHERE priority_tier  = qsraw.priority_tier
                AND hour_timestamp = TRUNC(qsraw.call_timestamp, 'HH')
          )
          AND EXISTS (
              SELECT 1 FROM que_stats_tool_hourly
              WHERE equip_id       = qsraw.equip_id
                AND hour_timestamp = TRUNC(qsraw.call_timestamp, 'HH')
          )
          AND (qsraw.dispatch_server IS NULL OR EXISTS (
              SELECT 1 FROM que_stats_dispatcher_hourly
              WHERE dispatch_server = qsraw.dispatch_server
                AND hour_timestamp  = TRUNC(qsraw.call_timestamp, 'HH')
          ))
          AND ROWNUM <= 10000;  -- Batch size

        EXIT WHEN SQL%ROWCOUNT = 0;  -- No more rows to delete

        v_rows_deleted := v_rows_deleted + SQL%ROWCOUNT;
        COMMIT;

        DBMS_OUTPUT.PUT_LINE('  -> Deleted ' || v_rows_deleted || ' rows so far...');

        -- Pause 2 seconds between batches to reduce load (Oracle 11g compatible)
        v_pause_start_time := SYSTIMESTAMP;
        v_pause_end_time := v_pause_start_time + NUMTODSINTERVAL(2, 'SECOND');
        WHILE SYSTIMESTAMP < v_pause_end_time LOOP
            NULL;
        END LOOP;

    END LOOP;

    DBMS_OUTPUT.PUT_LINE('  -> Total deleted: ' || v_rows_deleted || ' raw MAESTRO records (>48 hours, aggregated)');
    DBMS_OUTPUT.PUT_LINE('');

    -- ========================================================================
    -- STEP 4: Delete old FORCE_FRESH records (>7 days)
    -- Process in batches
    -- ========================================================================

    DBMS_OUTPUT.PUT_LINE('Deleting FORCE_FRESH data older than 7 days...');
    DBMS_OUTPUT.PUT_LINE('Processing in batches of 10,000 rows with 2-second pauses...');

    v_rows_deleted := 0;
    LOOP
        -- Delete in batches of 10,000 rows
        DELETE FROM que_stats_usage
        WHERE called_by = 'FORCE_FRESH'
          AND call_timestamp < SYSDATE - 7
          AND ROWNUM <= 10000;  -- Batch size

        EXIT WHEN SQL%ROWCOUNT = 0;

        v_rows_deleted := v_rows_deleted + SQL%ROWCOUNT;
        COMMIT;

        DBMS_OUTPUT.PUT_LINE('  -> Deleted ' || v_rows_deleted || ' rows so far...');

        -- Pause 2 seconds between batches
        v_pause_start_time := SYSTIMESTAMP;
        v_pause_end_time := v_pause_start_time + NUMTODSINTERVAL(2, 'SECOND');
        WHILE SYSTIMESTAMP < v_pause_end_time LOOP
            NULL;
        END LOOP;

    END LOOP;

    DBMS_OUTPUT.PUT_LINE('  -> Total deleted: ' || v_rows_deleted || ' FORCE_FRESH records (>7 days)');
    DBMS_OUTPUT.PUT_LINE('');

    -- ========================================================================
    -- STEP 5: Delete old aggregated data
    -- Process in batches
    -- ========================================================================

    DBMS_OUTPUT.PUT_LINE('Deleting old aggregated data...');

    -- Delete tier hourly records older than 90 days (in batches)
    DBMS_OUTPUT.PUT_LINE('Deleting tier hourly records older than 90 days...');
    v_rows_deleted := 0;
    LOOP
        DELETE FROM que_stats_tier_hourly
        WHERE hour_timestamp < SYSDATE - 90
          AND ROWNUM <= 10000;

        EXIT WHEN SQL%ROWCOUNT = 0;

        v_rows_deleted := v_rows_deleted + SQL%ROWCOUNT;
        COMMIT;

        IF SQL%ROWCOUNT > 0 THEN
            v_pause_start_time := SYSTIMESTAMP;
            v_pause_end_time := v_pause_start_time + NUMTODSINTERVAL(2, 'SECOND');
            WHILE SYSTIMESTAMP < v_pause_end_time LOOP
                NULL;
            END LOOP;
        END IF;
    END LOOP;
    DBMS_OUTPUT.PUT_LINE('  -> Deleted ' || v_rows_deleted || ' tier hourly records (>90 days)');

    -- Delete tool hourly records older than 90 days (in batches)
    DBMS_OUTPUT.PUT_LINE('Deleting tool hourly records older than 90 days...');
    v_rows_deleted := 0;
    LOOP
        DELETE FROM que_stats_tool_hourly
        WHERE hour_timestamp < SYSDATE - 90
          AND ROWNUM <= 10000;

        EXIT WHEN SQL%ROWCOUNT = 0;

        v_rows_deleted := v_rows_deleted + SQL%ROWCOUNT;
        COMMIT;

        IF SQL%ROWCOUNT > 0 THEN
            v_pause_start_time := SYSTIMESTAMP;
            v_pause_end_time := v_pause_start_time + NUMTODSINTERVAL(2, 'SECOND');
            WHILE SYSTIMESTAMP < v_pause_end_time LOOP
                NULL;
            END LOOP;
        END IF;
    END LOOP;
    DBMS_OUTPUT.PUT_LINE('  -> Deleted ' || v_rows_deleted || ' tool hourly records (>90 days)');

    -- Delete dispatcher hourly records older than 90 days (in batches)
    DBMS_OUTPUT.PUT_LINE('Deleting dispatcher hourly records older than 90 days...');
    v_rows_deleted := 0;
    LOOP
        DELETE FROM que_stats_dispatcher_hourly
        WHERE hour_timestamp < SYSDATE - 90
          AND ROWNUM <= 10000;

        EXIT WHEN SQL%ROWCOUNT = 0;

        v_rows_deleted := v_rows_deleted + SQL%ROWCOUNT;
        COMMIT;

        IF SQL%ROWCOUNT > 0 THEN
            v_pause_start_time := SYSTIMESTAMP;
            v_pause_end_time := v_pause_start_time + NUMTODSINTERVAL(2, 'SECOND');
            WHILE SYSTIMESTAMP < v_pause_end_time LOOP
                NULL;
            END LOOP;
        END IF;
    END LOOP;
    DBMS_OUTPUT.PUT_LINE('  -> Deleted ' || v_rows_deleted || ' dispatcher hourly records (>90 days)');

    COMMIT;

    DBMS_OUTPUT.PUT_LINE('');
    DBMS_OUTPUT.PUT_LINE('=============================================================');
    DBMS_OUTPUT.PUT_LINE('NIGHTLY JOB: Completed successfully');
    DBMS_OUTPUT.PUT_LINE('Finished: ' || TO_CHAR(SYSDATE, 'DD-MON-YYYY HH24:MI:SS'));
    DBMS_OUTPUT.PUT_LINE('=============================================================');

EXCEPTION
    WHEN OTHERS THEN
        ROLLBACK;
        DBMS_OUTPUT.PUT_LINE('');
        DBMS_OUTPUT.PUT_LINE('=============================================================');
        DBMS_OUTPUT.PUT_LINE('ERROR in NIGHTLY JOB');
        DBMS_OUTPUT.PUT_LINE('Error: ' || SQLERRM);
        DBMS_OUTPUT.PUT_LINE('Trace: ' || DBMS_UTILITY.FORMAT_ERROR_BACKTRACE);
        DBMS_OUTPUT.PUT_LINE('=============================================================');
        RAISE;
END sp_aggregate_stats_and_cleanup;