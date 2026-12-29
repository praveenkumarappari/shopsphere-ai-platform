with snapshots as (
    select explode(sequence(date('2025-07-01'), date('2026-10-01'), interval 1 month)) as as_of_date
), eligible as (
    select c.customer_id,c.country,c.registration_date,s.as_of_date
    from {{ ref('dim_customers') }} c cross join snapshots s
    where c.registration_date < s.as_of_date
), order_features as (
    select e.customer_id,e.as_of_date,
        count(*) as orders_180d,
        sum(case when o.order_date >= date_sub(e.as_of_date,30) then 1 else 0 end) as orders_30d,
        sum(case when o.order_date >= date_sub(e.as_of_date,90) then 1 else 0 end) as orders_90d,
        datediff(e.as_of_date,max(o.order_date)) as days_since_last_order,
        max(o.order_date) as latest_order_feature_date
    from eligible e
    join {{ ref('stg_orders') }} o on e.customer_id=o.customer_id
      and o.order_date >= date_sub(e.as_of_date,180) and o.order_date < e.as_of_date
    group by e.customer_id,e.as_of_date
), website as (
    select e.customer_id,e.as_of_date,count(*) as website_events_90d,
        sum(case when w.event_type='ADD_TO_CART' then 1 else 0 end) as carts_90d,
        max(w.event_timestamp) as latest_website_feature_timestamp
    from eligible e
    join {{ ref('stg_website_events') }} w on e.customer_id=w.customer_id
      and w.event_timestamp >= cast(date_sub(e.as_of_date,90) as timestamp)
      and w.event_timestamp < cast(e.as_of_date as timestamp)
    group by e.customer_id,e.as_of_date
)
select e.customer_id,e.as_of_date,e.country,
    datediff(e.as_of_date,e.registration_date) as tenure_days,
    o.orders_180d,o.orders_90d,o.orders_30d,o.days_since_last_order,
    coalesce(w.website_events_90d,0) as website_events_90d,
    coalesce(w.carts_90d,0) as carts_90d,
    o.latest_order_feature_date,w.latest_website_feature_timestamp
from eligible e
join order_features o on e.customer_id=o.customer_id and e.as_of_date=o.as_of_date
left join website w on e.customer_id=w.customer_id and e.as_of_date=w.as_of_date
