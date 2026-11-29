select hotel_id, hotel_name, city, star_rating, base_price_cents from {{ ref('stg_hotels') }}
