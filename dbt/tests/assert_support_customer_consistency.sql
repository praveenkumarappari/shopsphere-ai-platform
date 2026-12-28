select t.ticket_id,t.customer_id,o.customer_id as order_customer_id
from {{ ref('stg_support_tickets') }} t
join {{ ref('stg_orders') }} o on t.order_id=o.order_id
where t.customer_id<>o.customer_id
