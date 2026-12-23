select
    dbt_scd_id as product_key,
    product_id,
    product_name,
    category,
    brand,
    price,
    case
        when row_number() over (partition by product_id order by dbt_valid_from) = 1
            then timestamp '1900-01-01'
        else dbt_valid_from
    end as valid_from,
    coalesce(dbt_valid_to, timestamp '9999-12-31') as valid_to,
    dbt_valid_to is null as is_current
from {{ ref('products_snapshot') }}