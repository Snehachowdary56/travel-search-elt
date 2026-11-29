-- No raw email here: analysts join on user_id; email_hash is enough for matching.
select user_id, email_hash, country, signup_at, marketing_opt_in from {{ ref('stg_users') }}
