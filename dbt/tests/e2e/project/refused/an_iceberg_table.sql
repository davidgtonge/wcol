{{ config(enabled=var('refused', false), table_format='iceberg') }}
select id from {{ ref('customers') }}
