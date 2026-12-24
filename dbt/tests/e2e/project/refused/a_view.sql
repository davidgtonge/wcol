{{ config(enabled=var('refused', false), materialized='view') }}
select id from {{ ref('customers') }}
