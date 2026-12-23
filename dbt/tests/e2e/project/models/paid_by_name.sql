select c.name, count(*) as orders, max(p.total) as total
from {{ ref('stg_orders') }} o
join {{ ref('customers') }} c on o.customer_id = c.id
join {{ ref('paid_by_customer') }} p on p.customer_id = c.id
where o.status = 'paid'
group by c.name
