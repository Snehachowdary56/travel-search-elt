-- One row per search with what happened next: clicked a deal? booked? for how much?
with searches as (
    select search_id, user_id, session_id, platform, city, event_ts as searched_at, event_date, nights, guests
    from {{ ref('stg_events') }} where event_type = 'search'
),
clicks as (
    select search_id, count(*) as deal_clicks, min(event_ts) as first_click_at
    from {{ ref('stg_events') }} where event_type = 'deal_click' group by 1
),
bookings as (
    select search_id, count(*) as bookings, cast(sum(price_cents) as bigint) as revenue_cents
    from {{ ref('stg_events') }} where event_type = 'booking' group by 1
)
select
    s.*,
    coalesce(c.deal_clicks, 0)          as deal_clicks,
    c.first_click_at,
    coalesce(b.bookings, 0)             as bookings,
    coalesce(b.revenue_cents, 0)        as revenue_cents
from searches s
left join clicks c using (search_id)
left join bookings b using (search_id)
