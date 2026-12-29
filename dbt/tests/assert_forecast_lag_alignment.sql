select f.*
from {{ ref('daily_forecast_features') }} f
left join {{ ref('fct_daily_sales') }} s1 on s1.order_date=date_sub(f.target_date,1)
left join {{ ref('fct_daily_sales') }} s7 on s7.order_date=date_sub(f.target_date,7)
where abs(f.value_lag_1-coalesce(s1.gross_order_value,0))>0.01
   or abs(f.value_lag_7-coalesce(s7.gross_order_value,0))>0.01
