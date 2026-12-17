select * 
from {{ref ('fct_order_items') }}

where quantity <= 0