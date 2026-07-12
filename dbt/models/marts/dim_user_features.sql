WITH source AS (
    SELECT * FROM {{ source('clickstream', 'user_features') }}
)

SELECT
    user_id,
    total_events,
    total_sessions,
    total_revenue,
    ROUND(purchase_propensity::numeric, 4) AS purchase_propensity,
    ROUND(avg_events_per_session::numeric, 1) AS avg_events_per_session,
    purchases,
    cart_adds,
    devices_used,
    first_event_at,
    last_event_at,
    computed_at
FROM source
WHERE user_id IS NOT NULL
