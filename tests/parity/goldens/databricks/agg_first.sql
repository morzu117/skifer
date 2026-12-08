WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT `country`, FIRST(`country_name`) AS `name`
FROM (
  SELECT *
  FROM `ord`
) AS `_skifer_src`
GROUP BY `country`