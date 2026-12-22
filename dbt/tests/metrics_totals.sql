select o.listings_count, sum(n.listings_count) as by_neighbourhoods
from {{ ref('overall_metrics') }} as o
cross join {{ ref('neighbourhood_metrics') }} as n
group by o.listings_count
having o.listings_count <> sum(n.listings_count)
