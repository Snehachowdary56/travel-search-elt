{{ config(materialized='incremental', unique_key='event_id', incremental_strategy='delete+insert',
          on_schema_change='append_new_columns') }}
-- Incremental on load time, not event time, so late-arriving events are still picked up.
select event_id, event_type, user_id, session_id, platform, event_ts, event_date, app_version,
       search_id, hotel_id, price_cents, _loaded_at
from {{ ref('stg_events') }}
{% if is_incremental() %}
where _loaded_at > (select max(_loaded_at) from {{ this }})
{% endif %}
