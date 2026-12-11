WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT `country`, STDDEV(`unit_price`) AS `stdev`, VARIANCE(`unit_price`) AS `variance`
FROM (
  SELECT *
  FROM `ord`
) AS `_skifer_src`
GROUP BY `country`