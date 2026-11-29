select
    user_id,
    lower(trim(email))                         as email,
    sha256(lower(trim(email)))                 as email_hash,
    country,
    cast(signup_at as timestamp)               as signup_at,
    marketing_opt_in = 1                       as marketing_opt_in,
    cast(updated_at as timestamp)              as updated_at
from {{ source('raw', 'app_users') }}
