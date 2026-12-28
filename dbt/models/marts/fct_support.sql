select t.*, c.country, o.order_date
from {{ ref('stg_support_tickets') }} t
join {{ ref('dim_customers') }} c on t.customer_id=c.customer_id
join {{ ref('stg_orders') }} o on t.order_id=o.order_id
