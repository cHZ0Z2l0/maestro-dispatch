-- ============================================================================
-- SQL: aggregate_tier_hourly
-- Purpose: Calls sp_aggregate_tier_hourly stored procedure
--
-- This file is executed by cleanup_worker via db.execute_sql_file()
-- Aggregates que_stats_usage data into que_stats_tier_hourly
-- for the last 30 hours (handled internally by sp_aggregate_stats_and_cleanup)
--
-- Called from: sp_aggregate_stats_and_cleanup (Step 2, per-hour loop)
-- Parameters are passed as TIMESTAMP bind variables by the parent procedure
-- ============================================================================

BEGIN
    cim.sp_aggregate_tier_hourly(:p_start_hour, :p_end_hour);
END;
