select country, count(*) as events
from {{ source('lake', 'events') }}
group by country
