WITH `ord` AS (
  SELECT * FROM `orders`
  WHERE `unit_price` > '0.75' AND `amount` <= '50.5'
)
SELECT `order_id` AS `order_id`, `unit_price` AS `unit_price`
FROM `ord`