WITH `ord` AS (
  SELECT * FROM `orders`
  WHERE `country` IS NULL
)
SELECT `country` AS `country`
FROM `ord`