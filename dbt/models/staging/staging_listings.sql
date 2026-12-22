select
    * exclude (_id, _id_rn, _price, _latitude, _longitude, _reviews, _availability,
        _first_review, _last_review, _missing_neighbourhood, _bad_room_type,
        _bad_coordinates, _bad_review_dates),
    _price as price_normalized,
    _latitude as latitude_normalized,
    _longitude as longitude_normalized,
    (_price is null) as quality_flag_null_price,
    _missing_neighbourhood as quality_flag_missing_neighbourhood,
    _bad_coordinates as quality_flag_bad_coordinates,
    (_reviews is null or _reviews < 0) as quality_flag_bad_reviews,
    (_availability is null or _availability not between 0 and 365) as quality_flag_bad_availability,
    _bad_review_dates as quality_flag_inconsistent_review_dates
from {{ ref('checked_listings') }}
where not ((_id is null or _id_rn > 1) or coalesce(_price < 0, false) or _bad_room_type)
