WITH source AS (
    SELECT * FROM {{ ref('int_sessions') }}
)

SELECT
    session_id,
    user_id,
    user_tier,
    device,
    channel,
    session_start,
    session_end,
    session_duration_ms,
    session_duration_sec,
    events_in_session,
    unique_pages,
    cart_value,
    revenue,
    purchases,
    converted,
    session_date,
    session_hour
FROM source
