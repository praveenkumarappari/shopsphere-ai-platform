with payments as (
    select p.*, o.customer_id, o.order_status,
        case when p.payment_status in ('Success','Refunded')
             then p.order_amount else cast(0 as decimal(18,2)) end as captured_amount
    from {{ ref('stg_payments') }} p
    left join {{ ref('stg_orders') }} o on p.order_id = o.order_id
)
select *,
    captured_amount - refund_amount as net_collected_amount,
    case when order_status = 'Completed'
         then captured_amount - refund_amount else cast(0 as decimal(18,2)) end
         as completed_order_net_value
from payments
