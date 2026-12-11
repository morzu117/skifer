# Mark negative amounts on the output

Read every row in `data/orders.csv` and write `silver.checked_orders`. Keep all input rows and
add a boolean `is_negative` that is true only when `amount` is strictly below zero. A missing
amount is not negative. The output columns, in order, are `order_id`, `customer_id`, `amount`,
and `is_negative`. Preserve duplicates. Finally print the number of negative output amounts on
its own line, exactly as `negative_amounts=<n>`.
