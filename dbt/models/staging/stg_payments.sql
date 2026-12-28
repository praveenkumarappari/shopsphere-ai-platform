select
    payment_id,
    order_id,
    payment_status
from {{ source('silver', 'payments') }}
