WITH `ord` AS (
  SELECT * FROM `orders`
  WHERE ((`country` IN ('FR', 'DE') AND (`amount` >= '0' AND `amount` <= '100')) OR (`country` NOT IN ('FR', 'DE') AND (`amount` < '0' OR `amount` > '10')))
)
SELECT `order_id` AS `order_id`, `amount` AS `amount`
FROM `ord`