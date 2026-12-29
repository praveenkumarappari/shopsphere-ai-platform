with calendar as (
    select explode(sequence(date('2025-01-01'),date('2026-12-31'),interval 1 day)) as target_date
), dense as (
    select c.target_date,coalesce(s.gross_order_value,0) as placed_order_value
    from calendar c left join {{ ref('fct_daily_sales') }} s on c.target_date=s.order_date
), lagged as (
    select target_date,dayofweek(target_date) as day_of_week,month(target_date) as month_number,
        lag(placed_order_value,1) over(order by target_date) as value_lag_1,
        lag(placed_order_value,7) over(order by target_date) as value_lag_7,
        lag(placed_order_value,28) over(order by target_date) as value_lag_28,
        avg(placed_order_value) over(order by target_date rows between 7 preceding and 1 preceding) as value_avg_7,
        avg(placed_order_value) over(order by target_date rows between 28 preceding and 1 preceding) as value_avg_28
    from dense
)
select * from lagged where value_lag_28 is not null
