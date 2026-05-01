SELECT
  eqpid_clean
FROM
  (
    SELECT DISTINCT
      -- This removes ALL types of whitespace (tabs, spaces, etc.) 
	  REGEXP_REPLACE(eqpid, '\s+', '') AS eqpid_clean
    FROM
      indeng.apf_station_cfg@mfg )
WHERE
  1=1
  -- Now use "clean" names here with no extra spaces
AND eqpid_clean NOT IN ( 'JUMBO'                     ,
                       'HEARTBEAT'                   ,
                       'tempEQ'                      ,
                       'implantdashboard'            ,
                       'promisConstraintsAllStations',
                       'globalRule'                  ,
                       '*'                           ,
                       'photoRestrictionsTruthTable' ,
                       '10stageLookAhead'            ,
                       'WIEEquipmentLotSkipList'     ,
                       'photodashboard' )
AND eqpid_clean NOT        LIKE '%L'
AND UPPER(eqpid_clean) NOT LIKE 'CUSTOMRULE%'