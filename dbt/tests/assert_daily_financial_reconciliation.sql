with daily as (
 select sum(captured_amount) as captured_amount,sum(refund_amount) as refund_amount,
        sum(net_collected_amount) as net_collected_amount
 from {{ ref('fct_daily_sales') }}
), payment as (
 select sum(captured_amount) as captured_amount,sum(refund_amount) as refund_amount,
        sum(net_collected_amount) as net_collected_amount
 from {{ ref('fct_payments') }}
)
select d.*,p.net_collected_amount as payment_net
from daily d cross join payment p
where abs(d.captured_amount-p.captured_amount)>0.05
   or abs(d.refund_amount-p.refund_amount)>0.05
   or abs(d.net_collected_amount-p.net_collected_amount)>0.05
