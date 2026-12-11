WITH `ord` AS (
  SELECT * FROM `orders`
),
`cust` AS (
  SELECT `customer_id` AS `cust_id`, `name` AS `name`, `segment` AS `segment` FROM `customers`
)
SELECT `order_id` AS `order_id`, `customer_id` AS `customer_id`, `name` AS `customer_name`, `segment` AS `segment`
FROM `ord`
  FULL OUTER JOIN `cust` ON `ord`.`customer_id` = `cust`.`cust_id`