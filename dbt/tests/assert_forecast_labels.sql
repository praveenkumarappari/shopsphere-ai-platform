select f.target_date,count(l.target_date) as label_count
from {{ ref('daily_forecast_features') }} f
left join {{ ref('daily_forecast_labels') }} l on f.target_date=l.target_date
group by f.target_date
having count(l.target_date)<>1 or min(l.target_placed_order_value)<0
