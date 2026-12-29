select f.customer_id,f.as_of_date,count(l.customer_id) as label_count
from {{ ref('customer_churn_features') }} f
left join {{ ref('customer_churn_labels') }} l on f.customer_id=l.customer_id and f.as_of_date=l.as_of_date
group by f.customer_id,f.as_of_date
having count(l.customer_id)<>1 or min(l.churn_label) not in (0,1)
