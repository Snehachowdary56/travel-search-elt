-- Revenue must match across the booking fact, the search fact and the daily funnel.
with t as (
  select (select sum(price_cents) from {{ ref('fct_bookings') }}) as bookings_total,
         (select sum(revenue_cents) from {{ ref('fct_searches') }}) as searches_total,
         (select sum(revenue_cents) from {{ ref('search_funnel_daily') }}) as funnel_total
)
select * from t where bookings_total <> searches_total or searches_total <> funnel_total
