select o.order_date, p.product_id,
    sum(i.quantity) as ordered_units,
    sum(i.line_total) as gross_order_value,
    sum(case when o.order_status='Completed' then i.quantity else 0 end) as completed_units,
    sum(case when o.order_status='Completed' then i.line_total else 0 end) as completed_gross_value
from {{ ref('stg_order_items') }} i
join {{ ref('fct_orders') }} o on i.order_id=o.order_id
join {{ ref('dim_products') }} p on i.product_id=p.product_id
group by o.order_date,p.product_id
