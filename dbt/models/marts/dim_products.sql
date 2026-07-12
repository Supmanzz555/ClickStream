WITH source AS (
    SELECT DISTINCT
        product_id,
        category,
        price,
        COUNT(*) OVER (PARTITION BY product_id) AS total_views,
        COUNT(*) OVER (PARTITION BY product_id, category) AS category_views
    FROM {{ source('clickstream', 'raw_events') }}
    WHERE product_id > 0
      AND category != 'unknown'
)

SELECT
    product_id,
    category,
    price,
    total_views,
    category_views,
    ROW_NUMBER() OVER (PARTITION BY category ORDER BY total_views DESC) AS rank_in_category
FROM source
