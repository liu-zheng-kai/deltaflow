WITH cov AS (
  SELECT policy_id, COUNT(*) AS coverage_count, SUM(premium) AS total_premium
  FROM coverage
  GROUP BY policy_id
),
paid AS (
  SELECT policy_id, SUM(amount) AS paid_amount, MAX(paid_at) AS last_paid_at
  FROM payment
  WHERE status = 'SETTLED'
  GROUP BY policy_id
)
SELECT p.policy_id, p.status, c.customer_id, c.full_name, a.city, pr.product_name,
       parent.policy_number AS parent_policy_number,
       COALESCE(cov.coverage_count, 0) AS coverage_count,
       COALESCE(cov.total_premium, 0)  AS total_premium,
       COALESCE(paid.paid_amount, 0)   AS paid_amount,
       paid.last_paid_at
FROM policy p
JOIN customer c         ON c.customer_id = p.customer_id
LEFT JOIN address a     ON a.address_id = c.address_id
JOIN product pr         ON pr.product_id = p.product_id
LEFT JOIN policy parent ON parent.policy_id = p.parent_policy_id
LEFT JOIN cov           ON cov.policy_id = p.policy_id
LEFT JOIN paid          ON paid.policy_id = p.policy_id
