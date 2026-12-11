WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT `country`, LAST(`country_name`) AS `name`
FROM (
  SELECT *
  FROM `ord`
) AS `_skifer_src`
GROUP BY `country`