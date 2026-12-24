with orders as (
    select * from {{ ref('stg_orders') }}
)

select orders.day, orders.status, count(*) as orders
from orders
group by orders.day, orders.status
order by orders.day, orders.status
