select id, customer_id, amount, status, day
from {{ source('raw', 'orders') }}
where amount >= {{ var('min_amount', 0) }}
