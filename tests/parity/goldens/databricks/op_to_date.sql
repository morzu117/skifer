WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT TO_DATE(`order_date_text`, 'yyyy-MM-dd') AS `parsed_date`
FROM `ord`