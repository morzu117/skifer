WITH `fv` AS (
  SELECT * FROM `filter_values`
  WHERE `numeric_value` < '10'
)
SELECT `id` AS `id`, `numeric_value` AS `numeric_value`
FROM `fv`