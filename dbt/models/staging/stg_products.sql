select product_id, cast(launch_date as date) as launch_date, initial_stock
from {{ source('silver', 'products') }}
