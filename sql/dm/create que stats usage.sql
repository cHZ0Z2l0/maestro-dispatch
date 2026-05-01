-- ============================================================================
-- Table: que_stats_usage
-- Purpose: Tracks performance metrics and usage statistics for dispatch list generation
-- 
-- Logs every dispatch list generation attempt with timing, status, and context
-- Used for performance analysis, failure tracking, and usage reporting
-- ============================================================================

CREATE TABLE que_stats_usage (
    stat_id                     NUMBER PRIMARY KEY,
    equip_id                    VARCHAR2(100) NOT NULL,
    call_timestamp              TIMESTAMP NOT NULL,
    duration_seconds            NUMBER(10,3),
    command_duration_seconds    NUMBER(10,3),
    db_write_duration_seconds   NUMBER(10,3),
    queue_time_seconds          NUMBER(10,3),
    status                      VARCHAR2(20) NOT NULL,
    dispatch_list_size          NUMBER,
    error_message               VARCHAR2(4000),
    retry_count                 NUMBER DEFAULT 0,
    priority_tier               NUMBER(1),
    called_by                   VARCHAR2(20),
    worker_id                   VARCHAR2(50),
    dispatch_server             VARCHAR2(100),
    entry_date                  TIMESTAMP DEFAULT SYSDATE,
    CONSTRAINT chk_status CHECK (status IN ('SUCCESS', 'FAILED', 'TIMEOUT')),
    CONSTRAINT chk_tier CHECK (priority_tier IN (1, 2, 3) OR priority_tier IS NULL),
    CONSTRAINT chk_called_by CHECK (called_by IN ('MAESTRO', 'FORCE_FRESH') OR called_by IS NULL)
);

-- Indexes for common query patterns
CREATE INDEX idx_stats_equip_time ON que_stats_usage(equip_id, call_timestamp);
CREATE INDEX idx_stats_timestamp ON que_stats_usage(call_timestamp);
CREATE INDEX idx_stats_status ON que_stats_usage(status);
CREATE INDEX idx_stats_called_by ON que_stats_usage(called_by);

-- Comments for documentation
COMMENT ON TABLE que_stats_usage IS 'Performance and usage tracking for dispatch list generation';
COMMENT ON COLUMN que_stats_usage.stat_id IS 'Unique identifier for each stat record (auto-generated)';
COMMENT ON COLUMN que_stats_usage.equip_id IS 'Tool/Station identifier';
COMMENT ON COLUMN que_stats_usage.call_timestamp IS 'When the dispatch list generation was initiated';
COMMENT ON COLUMN que_stats_usage.duration_seconds IS 'Total worker execution time (start to finish)';
COMMENT ON COLUMN que_stats_usage.command_duration_seconds IS 'Time for status_tool.exe execution only';
COMMENT ON COLUMN que_stats_usage.db_write_duration_seconds IS 'Time for database MERGE/commit operation';
COMMENT ON COLUMN que_stats_usage.queue_time_seconds IS 'Time waiting in Maestro queue before worker started';
COMMENT ON COLUMN que_stats_usage.status IS 'Generation result: SUCCESS, FAILED, or TIMEOUT';
COMMENT ON COLUMN que_stats_usage.dispatch_list_size IS 'Size of generated dispatch list in bytes';
COMMENT ON COLUMN que_stats_usage.error_message IS 'Error details if status is FAILED or TIMEOUT';
COMMENT ON COLUMN que_stats_usage.retry_count IS 'Number of retry attempts before final status';
COMMENT ON COLUMN que_stats_usage.priority_tier IS 'Priority tier: 1 (High), 2 (Medium), 3 (Low)';
COMMENT ON COLUMN que_stats_usage.called_by IS 'Source: MAESTRO (proactive) or FORCE_FRESH (client-initiated)';
COMMENT ON COLUMN que_stats_usage.worker_id IS 'Identifier of worker process that handled the request';
COMMENT ON COLUMN que_stats_usage.dispatch_server IS 'Which dispatch server processed the request';
COMMENT ON COLUMN que_stats_usage.entry_date IS 'Timestamp when record was created';

-- Grant permissions (adjust as needed for your environment)
-- GRANT SELECT ON que_stats_usage TO <reporting_role>;
-- GRANT INSERT, SELECT ON que_stats_usage TO <maestro_role>;