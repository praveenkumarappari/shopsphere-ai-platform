select order_date,product_id,count(*) as row_count
from {{ ref('fct_product_sales') }} group by order_date,product_id
having count(*)>1 or order_date is null or product_id is null
