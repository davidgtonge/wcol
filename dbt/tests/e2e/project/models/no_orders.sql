select id, status from {{ ref('stg_orders') }} where id < 0
