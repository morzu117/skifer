WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT *, CASE WHEN `amount` > '0' THEN ROUND(`amount`, 2) ELSE 0 END AS `rounded`, CASE WHEN `note` IS NOT NULL THEN LOWER(`note`) ELSE 'missing' END AS `label`
FROM `ord`