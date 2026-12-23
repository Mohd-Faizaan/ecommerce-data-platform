select
    customer_id,
    customer_name,
    email,
    signup_date,
    city,
    state
from {{ ref('stg_customers') }}