select
    o.order_id,
    o.customer_id,
    o.product_id,
    p.product_key,
    o.order_date,
    o.order_status,
    o.quantity,
    o.unit_price,
    o.total_amount
from {{ ref('stg_orders') }} o
left join {{ ref('dim_products') }} p
    on o.product_id = p.product_id
   and o.order_date >= p.valid_from::date
   and o.order_date <  p.valid_to::date