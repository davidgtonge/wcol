{{ config(enabled=var('refused', false), materialized='incremental') }}
select id from {{ ref('customers') }}
