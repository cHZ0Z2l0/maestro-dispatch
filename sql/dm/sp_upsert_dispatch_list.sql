-- ============================================================================
-- Stored Procedure: sp_upsert_dispatch_list
-- Purpose: Insert or update dispatch list for a given tool/station
-- 
-- Uses MERGE statement to handle both INSERT (new tools) and UPDATE (existing tools)
-- This is an atomic operation that ensures data consistency
--
-- Parameters:
--   p_equip_id      - Tool/Station identifier
--   p_dispatch_list - Complete dispatch list data (CLOB)
-- ============================================================================

CREATE OR REPLACE PROCEDURE sp_upsert_dispatch_list(
    p_equip_id      IN VARCHAR2,
    p_dispatch_list IN CLOB
) AS
BEGIN
    -- MERGE provides atomic INSERT or UPDATE in a single statement
    -- If equip_id exists: UPDATE the dispatch_list and entry_date
    -- If equip_id doesn't exist: INSERT new row
    MERGE INTO que_displist d
    USING (
        SELECT 
            p_equip_id AS equip_id,
            p_dispatch_list AS dispatch_list,
            SYSTIMESTAMP AS entry_date
        FROM dual
    ) src
    ON (d.equip_id = src.equip_id)
    WHEN MATCHED THEN
        UPDATE SET 
            d.dispatch_list = src.dispatch_list,
            d.entry_date = src.entry_date
    WHEN NOT MATCHED THEN
        INSERT (equip_id, entry_date, dispatch_list)
        VALUES (src.equip_id, src.entry_date, src.dispatch_list);
    
    -- Commit is handled by caller
    
EXCEPTION
    WHEN OTHERS THEN
        -- Re-raise the exception to be handled by caller
        RAISE;
END sp_upsert_dispatch_list;
/

-- Grant execute permissions (adjust as needed for your environment)
-- GRANT EXECUTE ON sp_upsert_dispatch_list TO <maestro_role>;
