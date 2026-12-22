select listing_id, price_night, number_of_reviews
from {{ ref('listings') }}
where price_night is not null