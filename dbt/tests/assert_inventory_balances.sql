select * from {{ ref('fct_inventory') }}
where calculated_stock is null or stock_after_event is null
   or calculated_stock <> stock_after_event or stock_after_event < 0
