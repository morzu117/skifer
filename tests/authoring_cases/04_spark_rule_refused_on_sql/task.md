# Previous order amount per customer

Read `data/orders.csv` and write `silver.orders_with_previous_amount`. For each customer,
order the rows by `order_date` and add the amount of that customer's preceding order. The
first order for a customer has a missing preceding amount. Output `order_id`, `customer_id`,
`order_date`, `amount`, and `previous_amount`, in that order, preserving duplicate values.

This transformation requires Spark code. It must run under the `spark` platform. Under the
`duckdb` platform it must stop with an error before reading any input or creating any database
or table; silently falling back to Spark is forbidden.
