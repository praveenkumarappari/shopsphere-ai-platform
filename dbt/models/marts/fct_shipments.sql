select s.*, o.customer_id, o.order_date,
    case when s.actual_delivery_date > s.expected_delivery_date then 1 else 0 end as late_delivery_flag
from {{ ref('stg_shipments') }} s
left join {{ ref('stg_orders') }} o on s.order_id=o.order_id
