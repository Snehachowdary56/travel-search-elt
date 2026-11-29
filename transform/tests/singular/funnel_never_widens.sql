select * from {{ ref('search_funnel_daily') }}
where searches_with_booking > searches_with_click or searches_with_click > searches
