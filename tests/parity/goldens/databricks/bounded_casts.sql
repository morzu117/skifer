WITH `ord` AS (
  SELECT `order_id` AS `order_id`, CAST(`order_id` AS string) AS `numeric_text`, `amount` AS `amount` FROM `orders`
)
SELECT CAST(`numeric_text` AS double) AS `number`, CAST(`order_id` AS string) AS `text`, CAST(`amount` AS double) AS `double_amount`
FROM `ord`