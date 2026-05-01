create or replace PROCEDURE sp_aggregate_batch_summaries(
    p_start_hour IN TIMESTAMP,
    p_end_hour   IN TIMESTAMP
) AS
    v_rows_merged NUMBER := 0;
BEGIN
    DBMS_OUTPUT.PUT_LINE('--- Aggregating Batch Summaries ---');
    DBMS_OUTPUT.PUT_LINE('Hour window: ' || TO_CHAR(p_start_hour, 'DD-MON-YYYY HH24:MI') || ' to ' || TO_CHAR(p_end_hour, 'DD-MON-YYYY HH24:MI'));

    -- Aggregate batches that have ANY data in this hour window
    -- The time buffer guarantees these batches are complete
    MERGE INTO que_stats_batch_summary dest
    USING (
        SELECT 
            batch_id,
            MIN(call_timestamp) as cycle_start,
            MAX(call_timestamp) as cycle_end,
            ROUND((MAX(call_timestamp) - MIN(call_timestamp)) * 86400, 2) as cycle_duration_seconds,
            ROUND((MAX(call_timestamp) - MIN(call_timestamp)) * 1440, 2) as cycle_duration_minutes,
            COUNT(*) as total_tools,
            SUM(CASE WHEN priority_tier = 1 THEN 1 ELSE 0 END) as tier1_count,
            SUM(CASE WHEN priority_tier = 2 THEN 1 ELSE 0 END) as tier2_count,
            SUM(CASE WHEN priority_tier = 3 THEN 1 ELSE 0 END) as tier3_count,
            SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) as success_count,
            SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failed_count,
            SUM(CASE WHEN status = 'TIMEOUT' THEN 1 ELSE 0 END) as timeout_count,
            ROUND(SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0), 2) as success_rate_pct,
            ROUND(AVG(duration_seconds), 3) as avg_tool_duration,
            ROUND(MAX(duration_seconds), 3) as max_tool_duration,
            ROUND(MIN(duration_seconds), 3) as min_tool_duration,
            ROUND(AVG(command_duration_seconds), 3) as avg_command_duration,
            ROUND(AVG(db_write_duration_seconds), 3) as avg_db_write_duration,
            ROUND(AVG(queue_time_seconds), 3) as avg_queue_time
        FROM que_stats_usage
        WHERE batch_id IN (
            SELECT DISTINCT batch_id
            FROM que_stats_usage
            WHERE batch_id IS NOT NULL
              AND called_by = 'MAESTRO'
              AND call_timestamp >= p_start_hour
              AND call_timestamp < p_end_hour
        )
        GROUP BY batch_id
    ) src
    ON (dest.batch_id = src.batch_id)
    WHEN MATCHED THEN
        UPDATE SET
            dest.cycle_end = src.cycle_end,
            dest.cycle_duration_seconds = src.cycle_duration_seconds,
            dest.cycle_duration_minutes = src.cycle_duration_minutes,
            dest.total_tools = src.total_tools,
            dest.tier1_count = src.tier1_count,
            dest.tier2_count = src.tier2_count,
            dest.tier3_count = src.tier3_count,
            dest.success_count = src.success_count,
            dest.failed_count = src.failed_count,
            dest.timeout_count = src.timeout_count,
            dest.success_rate_pct = src.success_rate_pct,
            dest.avg_tool_duration = src.avg_tool_duration,
            dest.max_tool_duration = src.max_tool_duration,
            dest.min_tool_duration = src.min_tool_duration,
            dest.avg_command_duration = src.avg_command_duration,
            dest.avg_db_write_duration = src.avg_db_write_duration,
            dest.avg_queue_time = src.avg_queue_time
    WHEN NOT MATCHED THEN
        INSERT (
            batch_id, cycle_start, cycle_end,
            cycle_duration_seconds, cycle_duration_minutes,
            total_tools, tier1_count, tier2_count, tier3_count,
            success_count, failed_count, timeout_count, success_rate_pct,
            avg_tool_duration, max_tool_duration, min_tool_duration,
            avg_command_duration, avg_db_write_duration, avg_queue_time
        )
        VALUES (
            src.batch_id, src.cycle_start, src.cycle_end,
            src.cycle_duration_seconds, src.cycle_duration_minutes,
            src.total_tools, src.tier1_count, src.tier2_count, src.tier3_count,
            src.success_count, src.failed_count, src.timeout_count, src.success_rate_pct,
            src.avg_tool_duration, src.max_tool_duration, src.min_tool_duration,
            src.avg_command_duration, src.avg_db_write_duration, src.avg_queue_time
        );

    v_rows_merged := SQL%ROWCOUNT;

    IF v_rows_merged > 0 THEN
        DBMS_OUTPUT.PUT_LINE('  Merged ' || v_rows_merged || ' batch summaries');
    ELSE
        DBMS_OUTPUT.PUT_LINE('  No new batches to aggregate');
    END IF;

EXCEPTION
    WHEN OTHERS THEN
        DBMS_OUTPUT.PUT_LINE('ERROR in sp_aggregate_batch_summaries: ' || SQLERRM);
        DBMS_OUTPUT.PUT_LINE('Failed at hour: ' || TO_CHAR(p_start_hour, 'DD-MON-YYYY HH24:MI'));
        RAISE;
END sp_aggregate_batch_summaries;