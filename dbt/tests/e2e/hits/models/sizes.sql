select 'once' as files, count(*) as n from {{ source('web', 'hits') }}
union all
select 'twice' as files, count(*) as n from {{ source('web', 'hits_twice') }}
