with items as (
    select order_id, sum(quantity) as total_quantity, sum(line_total) as gross_order_value
    from {{ ref('stg_order_items') }} group by order_id
), payments as (
    select order_id,
        sum(case when payment_status = 'Success' then 1 else 0 end) as successful_payment_count,
        sum(case when payment_status = 'Refunded' then 1 else 0 end) as refunded_payment_count,
        sum(order_amount) as payment_order_amount,
        sum(captured_amount) as captured_amount,
        sum(refund_amount) as refund_amount,
        sum(net_collected_amount) as net_collected_amount,
        sum(completed_order_net_value) as completed_order_net_value
    from {{ ref('fct_payments') }} group by order_id
)
select o.order_id, o.customer_id, o.order_date, o.order_status, c.country,
    i.total_quantity, i.gross_order_value,
    coalesce(p.successful_payment_count,0) as successful_payment_count,
    coalesce(p.refunded_payment_count,0) as refunded_payment_count,
    p.payment_order_amount, p.captured_amount, p.refund_amount,
    p.net_collected_amount, p.completed_order_net_value
from {{ ref('stg_orders') }} o
left join items i on o.order_id=i.order_id
left join payments p on o.order_id=p.order_id
left join {{ ref('stg_customers') }} c on o.customer_id=c.customer_id
