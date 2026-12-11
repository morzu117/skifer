CREATE OR REPLACE VIEW `main`.`semantic_views`.`order_revenue` AS
SELECT
    m1.`segment` AS segment,
    SUM(m0.`amount`) AS revenue
FROM `main`.`gold`.`orders` AS m0
LEFT JOIN `main`.`gold`.`customers` AS m1
  ON m0.`customer_id` = m1.`customer_id`
WHERE m0.`status` = 'DONE'
  AND m0.`order_date` >= '2026-01-01'
GROUP BY m1.`segment`