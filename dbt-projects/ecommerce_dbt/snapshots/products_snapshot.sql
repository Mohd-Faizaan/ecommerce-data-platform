{% snapshot products_snapshot %}

{{
    config(
        target_schema='snapshots',
        unique_key='product_id',
        strategy='check',
        check_cols=['price', 'product_name', 'category', 'brand']
    )
}}

select * from {{ source('staging', 'products') }}

{% endsnapshot %}