select o.id, o.amount, c.name
from {{ ref('stg_orders') }} o
left join {{ ref('customers') }} c on o.customer_id = c.id
