-- ============================================================================
/*
-- SQL: insert_stats_usage
-- Purpose: Insert performance and usage statistics
-- 
-- This file is executed by worker via db.execute_sql_file()
-- Logs all metrics for performance analysis and reporting
--
-- Expects bind parameters:
--   :equip_id                  - Tool/Station identifier
--   :call_timestamp            - When generation started
--   :duration_seconds          - Total worker execution time
--   :command_duration_seconds  - status_tool.exe execution time
--   :db_write_duration_seconds - Database write time
--   :queue_time_seconds        - Time waiting for worker (optional)
--   :status                    - SUCCESS, FAILED, or TIMEOUT
--   :dispatch_list_size        - Size in bytes (optional)
--   :error_message             - Error details (optional)
--   :retry_count               - Number of retries (default 0)
--   :priority_tier             - 1, 2, or 3 (optional)
--   :called_by                 - MAESTRO or FORCE_FRESH (optional)
--   :worker_id                 - Worker identifier (optional)
--   :dispatch_server           - Which server responded (optional)
--   :batch_id					- the instance run of maestro (optional)
-- ============================================================================
*/

-- Insert performance statistics record into que_stats_usage
INSERT INTO cim.que_stats_usage (
    equip_id,
    call_timestamp,
    duration_seconds,
    command_duration_seconds,
    db_write_duration_seconds,
    queue_time_seconds,
    status,
    dispatch_list_size,
    error_message,
    retry_count,
    priority_tier,
    called_by,
    worker_id,
    dispatch_server,
    batch_id
) VALUES (
    :equip_id,
    :call_timestamp,
    :duration_seconds,
    :command_duration_seconds,
    :db_write_duration_seconds,
    :queue_time_seconds,
    :status,
    :dispatch_list_size,
    :error_message,
    :retry_count,
    :priority_tier,
    :called_by,
    :worker_id,
    :dispatch_server,
    :batch_id
)
