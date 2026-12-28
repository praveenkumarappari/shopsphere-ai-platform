select
    customer_id,
    country,
    city,
    cast(registration_date as date) as registration_date,
    acquisition_channel,
    customer_segment
from {{ source('silver', 'customers') }}
