select city, count(*) as searches, cast(sum(bookings) as bigint) as bookings, cast(sum(revenue_cents) as bigint) as revenue_cents,
       round(avg(nights), 2) as avg_nights
from {{ ref('fct_searches') }}
group by 1
