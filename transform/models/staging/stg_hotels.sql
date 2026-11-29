select hotel_id, name as hotel_name, city, star_rating, base_price_cents
from {{ source('raw', 'hotels') }}
