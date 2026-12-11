WITH `fv` AS (
  SELECT * FROM `filter_values`
  WHERE `text_value` < '10'
)
SELECT `id` AS `id`, `text_value` AS `text_value`
FROM `fv`