select
    event_date,
    platform,
    count(*)                                              as searches,
    count(*) filter (where clicked)                       as searches_with_click,
    count(*) filter (where booked)                        as searches_with_booking,
    cast(sum(bookings) as bigint)                         as bookings,
    cast(sum(revenue_cents) as bigint)                    as revenue_cents,
    round(count(*) filter (where clicked) / count(*), 4)  as click_rate,
    round(count(*) filter (where booked) / count(*), 4)   as booking_rate
from {{ ref('fct_searches') }}
group by 1, 2
