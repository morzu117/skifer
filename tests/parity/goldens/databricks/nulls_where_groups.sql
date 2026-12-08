WITH `ord` AS (
  SELECT * FROM `orders`
  WHERE `amount` IS NOT NULL
)
SELECT `order_id` AS `order_id`, `note` AS `note`
FROM `ord`
  WHERE `order_id` > '2' AND ((`note` IS NULL) OR (`note` IS NOT NULL AND `country` = 'FR'))