WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT `order_id` AS `order_id`, CASE WHEN `amount` < '0' THEN ABS(`amount`) ELSE `amount` END AS `magnitude`, CASE WHEN `note` IS NOT NULL THEN UPPER(`note`) ELSE 'missing' END AS `label`
FROM `ord`