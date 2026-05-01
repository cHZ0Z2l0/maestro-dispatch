-- List of tools that have had lot moves (evtype like '%AL') to their equipment type and that are UP in PROMIS:
with uptools as
  (
    select
      eqpid                  ,
      status prom_curr_eqstat,
      curavailability        ,
      changedt
    from
      (
        select
          eqpid          ,
          status         ,
          curavailability,
          changedt       ,
          row_number() over
                            (
                              partition by eqpid
                              order by changedt desc
                            )
          rn
        from
          app_schema.eqps
        where
          changedt > sysdate - 1 -- within the last 24 hrs to speed up query to app_schema.eqps -- tools in use will have had a status changes within a day
      )
    where
      rn                = 1   -- return only the latest status change
    and curavailability = 'U' -- UP status
  )
--select h.lotid,h.stage,h.eqptype,e.eqpid,curavailability
select distinct
  e.eqpid,
  e.eqptype
from
  app_schema.hist_lotevents hle
inner join
  app_schema.hist h
on
  h.lotid          = hle.lotid
and h.prevhisttime = hle.prevhisttime
inner join
  app_schema.equn e
on
  e.eqptype = h.eqptype -- equipment of eqtype from hist
inner join
  uptools ut
on
  ut.eqpid = e.eqpid -- tools currently in UP status
where
  hle.evtime   > sysdate - 10/1440 -- 10 minutes
and ((hle.evtype like '%AL'
and e.attribute2 in ('P',
                    'M' ,
                    'H' ,
                    'S') -- processing, metrology, handling, support
                    )
--or  1 <> 1)
or hle.evtype in ('NEOS', 'NTKO', 'DTKO', 'NTKI', 'DTKI', /* 'NAAL', 'DAAL', */ 'HOLD', 'RELS', 'SCRP', 'SPRI','SLTY','MGIN' ,'SOUT', 'SSRT', 'TERM', 'USUK', 'NSKN', 'USKN'))