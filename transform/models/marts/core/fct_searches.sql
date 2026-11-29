select search_id, user_id, platform, city, searched_at, event_date, nights, guests,
       deal_clicks, first_click_at, bookings, revenue_cents,
       deal_clicks > 0 as clicked, bookings > 0 as booked
from {{ ref('int_search_outcomes') }}
