WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT `order_id` AS `order_id`, ROUND(`amount`, 2) AS `rounded_2`, ROUND(`amount`, 0) AS `rounded_0`, ABS(`amount`) AS `absolute`, CEIL(`amount`) AS `ceiling`, COALESCE(`amount`, 0) AS `filled`, COALESCE(`amount`, 0) AS `coalesced`
FROM `ord`