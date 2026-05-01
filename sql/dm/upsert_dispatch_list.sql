-- ============================================================================
-- SQL: upsert_dispatch_list
-- Purpose: Calls sp_upsert_dispatch_list stored procedure
-- 
-- This file is executed by worker via db.execute_sql_file()
-- Expects bind parameters:
--   :equip_id      - Tool/Station identifier
--   :dispatch_list - Complete dispatch list data (CLOB)
-- ============================================================================

BEGIN
    cim.sp_upsert_dispatch_list(:equip_id, :dispatch_list);
END;
