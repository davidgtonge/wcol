{{ config(enabled=var('failing', false)) }}
select status from {{ ref('stg_orders') }} where status = 'new' group by status
