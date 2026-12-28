select event_id, product_id, cast(event_date as date) as event_date, event_type, quantity_change, stock_after_event
from {{ source('silver', 'inventory_events') }}
