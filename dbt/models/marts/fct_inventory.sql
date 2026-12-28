select i.*, p.launch_date, p.initial_stock,
    p.initial_stock + sum(i.quantity_change) over (
        partition by i.product_id order by i.event_date,i.event_id
        rows between unbounded preceding and current row
    ) as calculated_stock
from {{ ref('stg_inventory_events') }} i
join {{ ref('dim_products') }} p on i.product_id=p.product_id
