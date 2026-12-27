select id, name from {{ source('web', 'regions') }}
