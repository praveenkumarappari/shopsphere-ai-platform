select * from {{ ref('fct_orders') }}
where gross_order_value is null or payment_order_amount is null
   or abs(gross_order_value-payment_order_amount)>0.05
