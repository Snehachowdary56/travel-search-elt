-- Users who agreed to marketing and searched in the last 3 days without booking: the "abandoned search"
-- audience synced to the CRM by reverse ETL. Contains email, so access is protected to the marketing group.
with recent as (
    select user_id, max(searched_at) as last_search_at, mode(city) as top_city, count(*) as searches,
           cast(sum(bookings) as bigint) as bookings
    from {{ ref('fct_searches') }}
    where searched_at >= (select max(searched_at) from {{ ref('fct_searches') }}) - interval 3 day
    group by 1
),
lifetime as (
    select user_id, count(*) as lifetime_bookings, cast(sum(price_cents) as bigint) as lifetime_revenue_cents
    from {{ ref('fct_bookings') }} group by 1
)
select
    u.user_id                                          as external_id,
    u.email,
    w.top_city,
    w.searches                                         as searches_last_3d,
    cast(w.last_search_at as date)                     as last_search_date,
    coalesce(l.lifetime_bookings, 0)                   as lifetime_bookings,
    case when coalesce(l.lifetime_bookings, 0) >= 2 then 'returning_booker' else 'new_prospect' end as segment
from recent w
join {{ ref('stg_users') }} u using (user_id)
left join lifetime l using (user_id)
where u.marketing_opt_in and w.bookings = 0
