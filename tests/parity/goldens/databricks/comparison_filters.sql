WITH `ord` AS (
  SELECT * FROM `orders`
  WHERE `status` = 'DONE' AND `country` != 'IT' AND `order_id` > '1' AND `order_id` < '29' AND `amount` >= '0' AND `amount` <= '100'
)
SELECT `order_id` AS `order_id`, `amount` AS `amount`
FROM `ord`