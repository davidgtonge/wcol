select WatchID as id, UserID as user_id, RegionID as region_id, EventDate as day, URL as url, SearchPhrase as phrase
from {{ source('web', 'hits') }}
