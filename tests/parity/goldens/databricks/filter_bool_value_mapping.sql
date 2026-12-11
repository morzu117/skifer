WITH `fv` AS (
  SELECT * FROM `filter_values`
  WHERE `bool_value` = 'True'
)
SELECT `id` AS `id`, `bool_value` AS `bool_value`
FROM `fv`