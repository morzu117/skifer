WITH `ord` AS (
  SELECT * FROM `orders`
),
`cty` AS (
  SELECT * FROM `countries`
)
SELECT `country`, FIRST(`country_name`) AS `first_name`, LAST(`country_name`) AS `last_name`
FROM (
  SELECT *
  FROM `ord`
  INNER JOIN `cty` USING (`country`)
) AS `_skifer_src`
GROUP BY `country`