select payment_id, order_id, payment_method, payment_status, payment_timestamp, cast(order_amount as decimal(18,2)) as order_amount, cast(refund_amount as decimal(18,2)) as refund_amount, currency
from {{ source('silver', 'payments') }}
