WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT (amount * 2) AS `doubled`
FROM `ord`