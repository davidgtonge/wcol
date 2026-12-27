select RegionID, count(*) as visits
from {{ source('lake', 'visits') }}
group by RegionID
