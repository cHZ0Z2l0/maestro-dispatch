SELECT
  SUBSTR(usage_details, INSTR(usage_details, ':') + 2) AS station_id,
  SUM(usage_duration) time_drain                                    ,
  COUNT(*) as request_count
FROM
  cim.que_usage@cim
WHERE
  usage_entry_date >= SYSDATE - INTERVAL '30' DAY
GROUP BY
  usage_details
ORDER BY
  time_drain DESC