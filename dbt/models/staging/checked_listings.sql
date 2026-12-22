{{ config(materialized='ephemeral') }}
SELECT *,
       TRY_CAST(id AS BIGINT) AS _id,
       ROW_NUMBER() OVER (PARTITION BY id ORDER BY id) AS _id_rn,
       CASE
           WHEN price IS NULL OR trim(CAST(price AS VARCHAR)) = '' THEN NULL
           WHEN regexp_matches(trim(CAST(price AS VARCHAR)), '^-?\$?([0-9]{1,3}(,[0-9]{3})+|[0-9]+)(\.[0-9]+)?$')
           THEN TRY_CAST(
                    regexp_replace(
                        regexp_replace(trim(CAST(price AS VARCHAR)), '\$', '', 'g'),
                        ',', '', 'g'
                    ) AS DOUBLE
                )
           ELSE NULL
       END AS _price,
       TRY_CAST(latitude AS DOUBLE) AS _latitude,
       TRY_CAST(longitude AS DOUBLE) AS _longitude,
       TRY_CAST(number_of_reviews AS BIGINT) AS _reviews,
       TRY_CAST(availability_365 AS INTEGER) AS _availability,
       TRY_CAST(first_review AS DATE) AS _first_review,
       TRY_CAST(last_review AS DATE) AS _last_review,
       (neighbourhood_cleansed IS NULL OR trim(CAST(neighbourhood_cleansed AS VARCHAR)) = '') AS _missing_neighbourhood,
       (room_type IS NULL OR trim(CAST(room_type AS VARCHAR)) NOT IN
           ('Entire home/apt', 'Private room', 'Shared room', 'Hotel room')) AS _bad_room_type,
       (TRY_CAST(latitude AS DOUBLE) IS NULL OR TRY_CAST(longitude AS DOUBLE) IS NULL
           OR TRY_CAST(latitude AS DOUBLE) NOT BETWEEN -90 AND 90
           OR TRY_CAST(longitude AS DOUBLE) NOT BETWEEN -180 AND 180) AS _bad_coordinates,
       COALESCE(
           (TRY_CAST(number_of_reviews AS BIGINT) = 0 AND TRY_CAST(last_review AS DATE) IS NOT NULL)
           OR (TRY_CAST(number_of_reviews AS BIGINT) > 0 AND TRY_CAST(last_review AS DATE) IS NULL)
           OR (TRY_CAST(first_review AS DATE) > TRY_CAST(last_review AS DATE)),
           FALSE) AS _bad_review_dates
FROM {{ source('raw', 'listings_raw') }}