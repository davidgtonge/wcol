{{ config(enabled=var('iceberg', false)) }}
select country, count(*) as events
from {{ source('lake', 'events') }}
group by country
