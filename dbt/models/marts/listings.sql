SELECT
CAST(s.id AS BIGINT) AS listing_id,
        s.neighbourhood_cleansed AS neighbourhood,
        s.room_type AS room_type,
        CAST(s.price_normalized AS DOUBLE) AS price_night,
        CAST(s.number_of_reviews AS BIGINT) AS number_of_reviews,
        CAST(s.availability_365 AS BIGINT) AS availability_365,
        (s.number_of_reviews > 0) AS has_reviews,
        s.quality_flag_null_price AS price_missing_flag,
        s.quality_flag_missing_neighbourhood AS neighbourhood_missing_flag,
        s.quality_flag_bad_reviews AS reviews_invalid_flag,
        s.quality_flag_bad_availability AS availability_invalid_flag,
        s.quality_flag_inconsistent_review_dates AS review_dates_inconsistent_flag
    FROM {{ ref('staging_listings') }} AS s