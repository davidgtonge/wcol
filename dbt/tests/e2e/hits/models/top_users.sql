select r.name as region, u.user_id, u.views, u.place, u.first_day
from {{ ref('ranked_users') }} u
join {{ ref('regions') }} r on u.region_id = r.id
where u.place <= 3
