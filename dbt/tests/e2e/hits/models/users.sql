select region_id, user_id, count(*) as views, count(distinct url) as pages, min(day) as first_day
from {{ ref('stg_hits') }}
group by region_id, user_id
