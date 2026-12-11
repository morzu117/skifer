WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT `order_id` AS `order_id`, SPLIT(`sku`, '-')[0] AS `prefix`, SPLIT(`sku`, '-')[1] AS `number`
FROM `ord`