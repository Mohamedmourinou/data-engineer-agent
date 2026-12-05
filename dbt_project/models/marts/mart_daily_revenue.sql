select
    order_date,
    count(*) as orders,
    sum(units) as units,
    sum(order_amount) as revenue
from {{ ref('fct_orders') }}
where is_revenue
group by order_date
order by order_date
