select * from {{ ref('customer_churn_features') }}
where latest_order_feature_date>=as_of_date
 or latest_website_feature_timestamp>=cast(as_of_date as timestamp)
 or orders_180d<1 or orders_30d>orders_90d or orders_90d>orders_180d
