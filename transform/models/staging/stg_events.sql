-- One row per event: client retries removed, types cast, properties unpacked.
select
    event_id,
    event_type,
    user_id,
    session_id,
    platform,
    cast(event_ts as timestamp)                         as event_ts,
    cast(cast(event_ts as timestamp) as date)           as event_date,
    app_version,
    properties ->> 'search_id'                          as search_id,
    properties ->> 'city'                               as city,
    properties ->> 'hotel_id'                           as hotel_id,
    properties ->> 'booking_id'                         as booking_id,
    try_cast(properties ->> 'price_cents' as bigint)    as price_cents,
    try_cast(properties ->> 'nights' as integer)        as nights,
    try_cast(properties ->> 'guests' as integer)        as guests,
    _loaded_at
from {{ source('raw', 'events') }}
qualify row_number() over (partition by event_id order by _loaded_at, _file) = 1
