WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT `country`, APPROX_COUNT_DISTINCT(`customer_id`) AS `customers`
FROM (
  SELECT *
  FROM `ord`
) AS `_skifer_src`
GROUP BY `country`