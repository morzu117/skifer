WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT `country`, AVG(`unit_price`) AS `mean`
FROM (
  SELECT *
  FROM `ord`
) AS `_skifer_src`
GROUP BY `country`