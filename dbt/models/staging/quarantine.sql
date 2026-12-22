select
    * exclude (_id, _id_rn, _price, _latitude, _longitude, _reviews, _availability,
        _first_review, _last_review, _missing_neighbourhood, _bad_room_type,
        _bad_coordinates, _bad_review_dates),
    array_to_string(list_filter([
        case when (_id is null or _id_rn > 1) then 'unique_listing_id' end,
        case when coalesce(_price < 0, false) then 'price_negative' end,
        case when _bad_room_type then 'room_type_allowed' end
    ], x -> x is not null), ',') as quality_rule_ids,
    array_to_string(list_filter([
        case when (_id is null or _id_rn > 1) then 'Отсутствует или повторяется id объявления' end,
        case when coalesce(_price < 0, false) then 'Цена отрицательная' end,
        case when _bad_room_type then 'Тип жилья отсутствует или не входит в допустимый справочник' end
    ], x -> x is not null), '; ') as quarantine_reason
from {{ ref('checked_listings') }}
where (_id is null or _id_rn > 1) or coalesce(_price < 0, false) or _bad_room_type
