{{ config(enabled=var('refused', false)) }}
select o.id, c.name
from {{ ref('stg_orders') }} o
join {{ ref('customers') }} c on o.customer_id = c.id
