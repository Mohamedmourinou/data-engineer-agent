with items as (
    select
        order_id,
        count(*) as item_count,
        sum(quantity) as units,
        sum(line_amount) as order_amount
    from {{ ref('stg_order_items') }}
    group by order_id
)

select
    o.order_id,
    o.customer_id,
    o.order_date,
    o.status,
    coalesce(i.item_count, 0) as item_count,
    coalesce(i.units, 0) as units,
    coalesce(i.order_amount, 0) as order_amount,
    o.status in ('completed', 'shipped') as is_revenue
from {{ ref('stg_orders') }} as o
left join items as i using (order_id)
