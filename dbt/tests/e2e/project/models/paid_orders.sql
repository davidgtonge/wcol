{{ config(materialized='ephemeral') }}
select customer_id, amount from {{ ref('stg_orders') }} where status = 'paid'
