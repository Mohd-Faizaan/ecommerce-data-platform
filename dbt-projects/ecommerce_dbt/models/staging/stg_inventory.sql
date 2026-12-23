with ranked as (
    select
        product_id,
        snapshot_date,
        stock_quantity,
        warehouse_location,
        row_number() over (
            partition by product_id, snapshot_date
            order by loaded_at desc
        ) as rn
    from {{ source('staging', 'inventory') }}
)

select
    product_id,
    snapshot_date,
    stock_quantity,
    warehouse_location
from ranked
where rn = 1