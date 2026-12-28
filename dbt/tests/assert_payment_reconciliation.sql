select * from {{ ref('fct_payments') }}
where payment_status is null or order_amount is null or refund_amount is null or currency is null or currency <> 'EUR'
   or order_amount <= 0 or refund_amount < 0 or refund_amount > captured_amount
   or net_collected_amount < 0 or
   (payment_status='Refunded' and refund_amount <> order_amount) or
   (payment_status <> 'Refunded' and refund_amount <> 0) or
   order_status is null or
   (order_status='Completed' and payment_status <> 'Success') or
   (order_status='Cancelled' and payment_status not in ('Failed','Refunded')) or
   (order_status='Pending' and payment_status <> 'Pending')
