with ranked as (
    select
        order_id,
        customer_id,
        product_id,
        quantity,
        unit_price,
        total_amount,
        order_date,
        order_status,
        row_number() over (
            partition by order_id
            order by loaded_at desc
        ) as rn
    from {{ source('staging', 'orders') }}
)

select
    order_id,
    customer_id,
    product_id,
    quantity,
    unit_price,
    total_amount,
    order_date,
    order_status
from ranked
where rn = 1