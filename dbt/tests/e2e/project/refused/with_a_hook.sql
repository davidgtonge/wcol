{{ config(enabled=var('refused', false), post_hook='grant select on x to y') }}
select id from {{ ref('customers') }}
