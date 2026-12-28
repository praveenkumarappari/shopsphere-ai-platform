select shipment_id, order_id, carrier, shipping_date, expected_delivery_date, actual_delivery_date, delivery_status, delay_days, destination_country
from {{ source('silver', 'shipments') }}
