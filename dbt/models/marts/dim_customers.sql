select
    customer_id,
    country,
    city,
    registration_date,
    acquisition_channel,
    customer_segment
from {{ ref('stg_customers') }}
