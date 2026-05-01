-- Useful queries for analyzing Maestro cycle performance using batch_id

-- 1. Summary of recent cycles (last 10 batches)
SELECT 
    batch_id,
    MIN(call_timestamp) as cycle_start,
    MAX(call_timestamp) as cycle_end,
    ROUND((MAX(call_timestamp) - MIN(call_timestamp)) * 86400, 1) as cycle_duration_seconds,
    COUNT(*) as total_tools,
    SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) as successful_tools,
    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failed_tools,
    ROUND(AVG(duration_seconds), 2) as avg_tool_duration,
    ROUND(MAX(duration_seconds), 2) as max_tool_duration,
    ROUND(MIN(duration_seconds), 2) as min_tool_duration
FROM que_stats_usage
WHERE batch_id IS NOT NULL
AND called_by = 'MAESTRO'
GROUP BY batch_id
ORDER BY MIN(call_timestamp) DESC
FETCH FIRST 10 ROWS ONLY;

-- 2. Detailed view of a specific batch
-- Replace '260123-162530' with your actual batch_id
SELECT 
    equip_id,
    TO_CHAR(call_timestamp, 'HH24:MI:SS') as time,
    ROUND(duration_seconds, 2) as total_sec,
    ROUND(command_duration_seconds, 2) as cmd_sec,
    ROUND(db_write_duration_seconds, 2) as db_sec,
    ROUND(queue_time_seconds, 2) as queue_sec,
    priority_tier,
    status,
    dispatch_list_size,
    worker_id
FROM que_stats_usage
WHERE batch_id = '260123-162530'
ORDER BY call_timestamp;

-- 3. Tier distribution by batch
SELECT 
    batch_id,
    MIN(call_timestamp) as cycle_start,
    COUNT(*) as total_tools,
    SUM(CASE WHEN priority_tier = 1 THEN 1 ELSE 0 END) as tier1_count,
    SUM(CASE WHEN priority_tier = 2 THEN 1 ELSE 0 END) as tier2_count,
    SUM(CASE WHEN priority_tier = 3 THEN 1 ELSE 0 END) as tier3_count,
    ROUND(AVG(duration_seconds), 2) as avg_duration
FROM que_stats_usage
WHERE batch_id IS NOT NULL
AND called_by = 'MAESTRO'
GROUP BY batch_id
ORDER BY MIN(call_timestamp) DESC
FETCH FIRST 20 ROWS ONLY;

-- 4. Slowest batches (longest cycle duration)
SELECT 
    batch_id,
    MIN(call_timestamp) as cycle_start,
    ROUND((MAX(call_timestamp) - MIN(call_timestamp)) * 86400, 1) as cycle_duration_seconds,
    ROUND((MAX(call_timestamp) - MIN(call_timestamp)) * 1440, 1) as cycle_duration_minutes,
    COUNT(*) as total_tools,
    ROUND(AVG(duration_seconds), 2) as avg_tool_duration
FROM que_stats_usage
WHERE batch_id IS NOT NULL
AND called_by = 'MAESTRO'
AND call_timestamp >= SYSDATE - 7
GROUP BY batch_id
ORDER BY cycle_duration_seconds DESC
FETCH FIRST 10 ROWS ONLY;

-- 5. Batch success rate analysis
SELECT 
    batch_id,
    MIN(call_timestamp) as cycle_start,
    COUNT(*) as total_tools,
    SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) as success_count,
    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failed_count,
    ROUND(SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as success_rate_pct
FROM que_stats_usage
WHERE batch_id IS NOT NULL
AND called_by = 'MAESTRO'
GROUP BY batch_id
ORDER BY MIN(call_timestamp) DESC
FETCH FIRST 20 ROWS ONLY;

-- 6. Average cycle duration by time of day
SELECT 
    TO_CHAR(MIN(call_timestamp), 'HH24') as hour_of_day,
    COUNT(DISTINCT batch_id) as batch_count,
    ROUND(AVG((MAX(call_timestamp) - MIN(call_timestamp)) * 1440), 2) as avg_cycle_minutes,
    ROUND(AVG(COUNT(*)), 1) as avg_tools_per_batch
FROM que_stats_usage
WHERE batch_id IS NOT NULL
AND called_by = 'MAESTRO'
AND call_timestamp >= SYSDATE - 7
GROUP BY batch_id, TO_CHAR(MIN(call_timestamp), 'HH24')
GROUP BY TO_CHAR(MIN(call_timestamp), 'HH24')
ORDER BY hour_of_day;

-- 7. Tools that failed in recent batches
SELECT 
    batch_id,
    equip_id,
    call_timestamp,
    ROUND(duration_seconds, 2) as duration_sec,
    status,
    error_message,
    retry_count
FROM que_stats_usage
WHERE batch_id IS NOT NULL
AND called_by = 'MAESTRO'
AND status = 'FAILED'
AND call_timestamp >= SYSDATE - 7
ORDER BY call_timestamp DESC;

-- 8. Most recent batch detailed summary
WITH latest_batch AS (
    SELECT batch_id
    FROM que_stats_usage
    WHERE batch_id IS NOT NULL
    AND called_by = 'MAESTRO'
    ORDER BY call_timestamp DESC
    FETCH FIRST 1 ROW ONLY
)
SELECT 
    s.batch_id,
    TO_CHAR(MIN(s.call_timestamp), 'DD-MON-YYYY HH24:MI:SS') as cycle_start,
    TO_CHAR(MAX(s.call_timestamp), 'DD-MON-YYYY HH24:MI:SS') as last_tool_time,
    ROUND((MAX(s.call_timestamp) - MIN(s.call_timestamp)) * 1440, 2) as cycle_duration_minutes,
    COUNT(*) as total_tools,
    SUM(CASE WHEN priority_tier = 1 THEN 1 ELSE 0 END) || ' (Tier 1)' as high_priority,
    SUM(CASE WHEN priority_tier = 2 THEN 1 ELSE 0 END) || ' (Tier 2)' as medium_priority,
    SUM(CASE WHEN priority_tier = 3 THEN 1 ELSE 0 END) || ' (Tier 3)' as baseline,
    SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) || ' (' || 
        ROUND(SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) || '%)' as success_rate,
    ROUND(AVG(duration_seconds), 2) || 's (avg)' as avg_duration,
    ROUND(MAX(duration_seconds), 2) || 's (max)' as max_duration,
    ROUND(MIN(duration_seconds), 2) || 's (min)' as min_duration,
    ROUND(AVG(command_duration_seconds), 2) || 's (avg cmd)' as avg_cmd_duration
FROM que_stats_usage s
INNER JOIN latest_batch lb ON s.batch_id = lb.batch_id
GROUP BY s.batch_id;

-- 9. Compare cycle performance over last 7 days
SELECT 
    TO_CHAR(MIN(call_timestamp), 'DD-MON') as date,
    COUNT(DISTINCT batch_id) as cycles_count,
    ROUND(AVG((MAX(call_timestamp) - MIN(call_timestamp)) * 1440), 2) as avg_cycle_minutes,
    ROUND(AVG(COUNT(*)), 1) as avg_tools_per_cycle,
    ROUND(AVG(SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) * 100.0 / COUNT(*)), 2) as avg_success_rate
FROM que_stats_usage
WHERE batch_id IS NOT NULL
AND called_by = 'MAESTRO'
AND call_timestamp >= SYSDATE - 7
GROUP BY batch_id, TO_CHAR(MIN(call_timestamp), 'DD-MON')
GROUP BY TO_CHAR(MIN(call_timestamp), 'DD-MON')
ORDER BY TO_DATE(TO_CHAR(MIN(call_timestamp), 'DD-MON'), 'DD-MON');

-- 10. Find tools that consistently take longest across batches
SELECT 
    equip_id,
    COUNT(DISTINCT batch_id) as batches_processed,
    ROUND(AVG(duration_seconds), 2) as avg_duration,
    ROUND(MAX(duration_seconds), 2) as max_duration,
    ROUND(MIN(duration_seconds), 2) as min_duration,
    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failure_count
FROM que_stats_usage
WHERE batch_id IS NOT NULL
AND called_by = 'MAESTRO'
AND call_timestamp >= SYSDATE - 7
GROUP BY equip_id
HAVING COUNT(DISTINCT batch_id) >= 5
ORDER BY avg_duration DESC
FETCH FIRST 20 ROWS ONLY;
