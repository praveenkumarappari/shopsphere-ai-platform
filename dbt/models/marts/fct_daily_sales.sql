select
    order_date,

    count(*) as total_orders,

    sum(
        case when order_status = 'Completed'
        then 1 else 0 end
    ) as completed_orders,

    sum(
        case when order_status = 'Cancelled'
        then 1 else 0 end
    ) as cancelled_orders,

    sum(
        case when order_status = 'Pending'
        then 1 else 0 end
    ) as pending_orders,

    sum(gross_order_value) as gross_order_value,

    sum(
        case
            when order_status = 'Completed'
                and successful_payment_count > 0
                and refunded_payment_count = 0
            then gross_order_value
            else 0
        end
    ) as paid_completed_order_value

from {{ ref('fct_orders') }}

group by order_date
