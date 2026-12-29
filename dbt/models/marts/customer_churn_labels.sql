select
    f.customer_id,
    f.as_of_date,
    date_add(f.as_of_date, 90) as label_window_end,
    case
        when count(o.order_id) = 0 then 1
        else 0
    end as churn_label
from {{ ref('customer_churn_features') }} f
left join {{ ref('stg_orders') }} o
    on f.customer_id = o.customer_id
    and o.order_date >= f.as_of_date
    and o.order_date < date_add(f.as_of_date, 90)
    and o.order_status = 'Completed'
where date_add(f.as_of_date, 90) <= date('2027-01-01')
group by f.customer_id, f.as_of_date