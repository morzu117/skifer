WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT SPLIT(`sku`, '-')[0] AS `prefix`
FROM `ord`