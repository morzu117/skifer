WITH `ord` AS (
  SELECT * FROM `orders`
  WHERE `sku` LIKE '%123%' AND NOT (`sku` LIKE '%456%') AND `sku` LIKE 'AB%' AND `sku` LIKE '%X' AND `sku` LIKE 'AB%' AND NOT (`sku` LIKE 'CD%')
)
SELECT `order_id` AS `order_id`, `sku` AS `sku`
FROM `ord`