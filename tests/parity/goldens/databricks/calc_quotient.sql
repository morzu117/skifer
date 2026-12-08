WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT (`order_id` / 2) AS `out`
FROM `ord`