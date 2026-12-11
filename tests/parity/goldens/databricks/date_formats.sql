WITH `ord` AS (
  SELECT * FROM `orders`
)
SELECT `order_id` AS `order_id`, `order_date` AS `original`, TO_DATE(`order_date_text`, 'yyyy-MM-dd') AS `iso_date`, TO_DATE(`order_date_fr`, 'dd/MM/yyyy') AS `fr_date`
FROM `ord`