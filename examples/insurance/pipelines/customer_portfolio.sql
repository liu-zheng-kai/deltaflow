SELECT c.customer_id, c.full_name,
       COUNT(p.policy_id) AS policy_count,
       SUM(cv.premium)    AS total_premium
FROM customer c
LEFT JOIN policy p    ON p.customer_id = c.customer_id
LEFT JOIN coverage cv ON cv.policy_id = p.policy_id
GROUP BY c.customer_id, c.full_name
