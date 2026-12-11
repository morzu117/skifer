WITH `ord` AS (
  SELECT `order_id` AS `order_id`, TRIM(`note`) AS `note` FROM `orders`
)
SELECT `order_id` AS `order_id`, UPPER(`note`) AS `upper_note`, LOWER(`note`) AS `lower_note`, LENGTH(`note`) AS `size`, SUBSTRING(`note`, 1, 2) AS `prefix`, SUBSTRING(`note`, 4, 3) AS `middle`
FROM `ord`