select
    order_id,
    product_id,
    quantity,
    cast(line_total as decimal(18, 2)) as line_total
from {{ source('silver', 'order_items') }}
