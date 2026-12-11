# Filter and select orders

Create a small project that reads `data/orders.csv`. Keep orders whose status is `ACTIVE` or
`PENDING` and whose amount is present and at least 100. Write `silver.filtered_orders` with,
in this exact order, `order_id`, `customer_id`, and `amount`. Preserve duplicate input rows:
they represent distinct received events even when their business values match.
