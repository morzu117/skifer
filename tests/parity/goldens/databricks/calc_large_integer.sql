WITH `ord` AS (
  SELECT `order_id` AS `a` FROM `orders`
)
SELECT (`a` + 9223372036854775808) AS `out`
FROM `ord`