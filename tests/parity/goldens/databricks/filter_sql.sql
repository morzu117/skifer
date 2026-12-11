WITH `ord` AS (
  SELECT * FROM `orders`
  WHERE (amount > 0)
)
SELECT `order_id` AS `order_id`
FROM `ord`