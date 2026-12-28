with orders as (
    select customer_id, count(*) as total_orders,
        sum(case when order_status='Completed' then 1 else 0 end) as completed_orders,
        sum(completed_order_net_value) as historical_completed_net_value,
        min(order_date) as first_order_date, max(order_date) as last_order_date
    from {{ ref('fct_orders') }} group by customer_id
)
select c.customer_id, c.country,
    coalesce(o.total_orders,0) as total_orders,
    coalesce(o.completed_orders,0) as completed_orders,
    coalesce(o.historical_completed_net_value,0) as historical_completed_net_value,
    o.first_order_date,o.last_order_date
from {{ ref('dim_customers') }} c
left join orders o on c.customer_id=o.customer_id
