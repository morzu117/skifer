WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT `country_code`, SUM(`amount`) AS `total`, MIN(`amount`) AS `minimum`, MAX(`amount`) AS `maximum`, COUNT(`order_id`) AS `nb_orders`, COUNT(*) AS `nb_rows`, COUNT(DISTINCT `customer_id`) AS `customers`, SUM(DISTINCT `amount`) AS `distinct_total`
FROM (
  SELECT *, UPPER(`country`) AS `country_code`
  FROM `ord`
) AS `_skifer_src`
GROUP BY `country_code`
HAVING `nb_orders` > '1'