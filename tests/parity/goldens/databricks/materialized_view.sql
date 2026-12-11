CREATE MATERIALIZED VIEW `main`.`gold`.`order_totals`
  SCHEDULE EVERY 6 HOURS
AS
WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT `country`, SUM(`order_id`) AS `total_ids`
FROM (
  SELECT *
  FROM `ord`
) AS `_skifer_src`
GROUP BY `country`