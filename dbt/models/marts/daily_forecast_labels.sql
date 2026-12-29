select f.target_date,coalesce(s.gross_order_value,0) as target_placed_order_value
from {{ ref('daily_forecast_features') }} f
left join {{ ref('fct_daily_sales') }} s on f.target_date=s.order_date
