with grouped as (
    select neighbourhood,
           count(*) as listings_count,
           count(price_night) as price_count,
           sum(price_night) as price_sum,
           avg(price_night) as avg_price,
           median(price_night) as median_price,
           sum(number_of_reviews) as reviews_sum,
           avg(number_of_reviews) as avg_reviews
    from {{ ref('listings') }}
    group by neighbourhood
)
select *,
       100.0 * listings_count / nullif(sum(listings_count) over (), 0) as percent_of_listings
from grouped