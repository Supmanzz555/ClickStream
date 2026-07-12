WITH source AS (
    SELECT * FROM {{ ref('stg_clickstream') }}
    WHERE bot = false
)

SELECT
    event_id,
    user_id,
    session_id,
    product_id,
    page,
    category,
    price,
    action,
    device,
    channel,
    duration_ms,
    event_timestamp,
    event_date,
    user_tier
FROM source
