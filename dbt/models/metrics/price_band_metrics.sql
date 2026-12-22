with banded as (
    select price_night, number_of_reviews,
           ntile(4) over (order by price_night, listing_id) as price_quartile
    from {{ ref('distribution_values') }}
)
select price_quartile,
       count(*) as listings_count,
       min(price_night) as min_price,
       max(price_night) as max_price,
       median(price_night) as median_price,
       median(number_of_reviews) as median_reviews,
       avg(number_of_reviews) as avg_reviews
from banded
group by price_quartile