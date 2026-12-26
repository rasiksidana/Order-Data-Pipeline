SELECT id AS store_id, name AS store_name
FROM {{ source('raw', 'stores') }}
