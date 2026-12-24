{{ config(enabled=var('refused', false)) }}
select id from {{ source('raw', 'undeclared') }}
