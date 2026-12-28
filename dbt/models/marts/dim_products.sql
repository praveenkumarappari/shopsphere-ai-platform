select product_id, launch_date, initial_stock
from {{ ref('stg_products') }}
