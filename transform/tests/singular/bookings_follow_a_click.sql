-- Every booking must come after a deal click on the same search and hotel.
select b.booking_id
from {{ ref('fct_bookings') }} b
left join {{ ref('fct_events') }} c
  on c.event_type = 'deal_click' and c.search_id = b.search_id and c.hotel_id = b.hotel_id and c.event_ts <= b.booked_at
group by b.booking_id
having count(c.event_id) = 0
