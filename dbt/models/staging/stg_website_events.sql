select event_id, customer_id, product_id, event_type, event_timestamp, device
from {{ source('silver', 'website_events') }}
