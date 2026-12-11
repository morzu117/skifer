# Customer revenue after an outer join

Read `data/orders.csv` and `data/customers.csv`. Join every order and every customer by
`customer_id`, retaining unmatched rows from both sides. Only after that join, keep rows whose
order amount is at least 100. Aggregate by customer segment and write
`gold.segment_revenue`, with columns `segment`, `total_amount`, and `order_count` in that order.
The count is the number of qualifying order identifiers. A missing segment is a valid group,
and duplicate orders must remain duplicated.
