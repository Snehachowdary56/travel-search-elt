select booking_id, search_id, user_id, hotel_id, platform, event_ts as booked_at, event_date as booked_date,
       price_cents
from {{ ref('stg_events') }}
where event_type = 'booking'
