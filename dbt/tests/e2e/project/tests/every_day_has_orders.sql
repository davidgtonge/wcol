select day, count(*) as n from {{ ref('status_by_day') }} group by day having count(*) = 0
