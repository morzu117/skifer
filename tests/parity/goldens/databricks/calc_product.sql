WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT ((-(`amount` + 1)) * 2) AS `out`
FROM `ord`