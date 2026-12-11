WITH `ord` AS (
  SELECT * FROM `orders`
  WHERE `sku` LIKE 'AB\\-%'
)
SELECT `order_id` AS `order_id`
FROM `ord`