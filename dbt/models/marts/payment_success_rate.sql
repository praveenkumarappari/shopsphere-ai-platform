select cast(payment_timestamp as date) as payment_date, payment_method,
    count(*) as payment_count,
    sum(case when payment_status='Success' then 1 else 0 end) as successful_count,
    sum(case when payment_status='Refunded' then 1 else 0 end) as refunded_count,
    sum(case when payment_status='Pending' then 1 else 0 end) as pending_count,
    cast(sum(case when payment_status='Success' then 1 else 0 end) as double)
      / count(*) as success_rate
from {{ ref('fct_payments') }}
group by cast(payment_timestamp as date),payment_method
