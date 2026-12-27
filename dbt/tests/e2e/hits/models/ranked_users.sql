select region_id, user_id, views, pages, first_day,
  row_number() over (partition by region_id order by views desc, user_id) as place,
  sum(views) over (partition by region_id) as region_views
from {{ ref('users') }}
