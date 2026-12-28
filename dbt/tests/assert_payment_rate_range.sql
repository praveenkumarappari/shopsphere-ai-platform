select * from {{ ref('payment_success_rate') }}
where success_rate is null or success_rate < 0 or success_rate > 1
