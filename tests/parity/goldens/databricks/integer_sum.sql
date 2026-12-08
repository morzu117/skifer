WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT `country`, SUM(`order_id`) AS `total_ids`
FROM (
  SELECT *
  FROM `ord`
) AS `_skifer_src`
GROUP BY `country`