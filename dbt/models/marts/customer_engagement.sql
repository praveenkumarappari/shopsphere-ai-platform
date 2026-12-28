with web as (
    select customer_id, count(*) as website_event_count,
        sum(case when event_type='ADD_TO_CART' then 1 else 0 end) as add_to_cart_count,
        max(event_timestamp) as last_website_event
    from {{ ref('fct_website_activity') }} group by customer_id
), orders as (
    select customer_id, count(*) as order_count
    from {{ ref('fct_orders') }} group by customer_id
), support as (
    select customer_id, count(*) as ticket_count, avg(satisfaction_score) as avg_satisfaction
    from {{ ref('fct_support') }} group by customer_id
)
select c.customer_id, coalesce(w.website_event_count,0) as website_event_count,
    coalesce(w.add_to_cart_count,0) as add_to_cart_count,w.last_website_event,
    coalesce(o.order_count,0) as order_count,
    coalesce(s.ticket_count,0) as ticket_count,s.avg_satisfaction
from {{ ref('dim_customers') }} c
left join web w on c.customer_id=w.customer_id
left join orders o on c.customer_id=o.customer_id
left join support s on c.customer_id=s.customer_id
