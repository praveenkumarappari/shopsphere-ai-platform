select w.*, c.country
from {{ ref('stg_website_events') }} w
join {{ ref('dim_customers') }} c on w.customer_id=c.customer_id
