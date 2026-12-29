select target_date,count(*) as row_count from {{ ref('daily_forecast_features') }}
group by target_date having count(*)<>1 or target_date is null
