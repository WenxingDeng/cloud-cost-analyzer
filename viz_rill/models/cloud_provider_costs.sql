-- @materialize: true
-- Materialized: stored once as a DuckDB table (rebuilt when the data is refreshed, see `make rill-refresh`)
-- instead of re-reading the GCP parquet on every dashboard query.
-- GCP, MongoDB Atlas, AWS and Vercel cost per day side by side (DuckDB mode only).
-- GCP and AWS are net cost after credits (as on their own pages); Atlas is the billed line item cost; Vercel
-- is App Studio's v0 usage. Vercel is billed through AWS Marketplace, but the AWS loader leaves it out.
-- service: GCP service / Atlas category / AWS service / Vercel product (v0).
-- component: GCP project / Atlas project and cluster / AWS linked account / Vercel account.
-- estimated_cost: the part of cost App Studio estimated for Vercel (0 for the other providers).
-- Stored as daily totals per provider, service and component: same totals, far fewer rows than the hourly
-- GCP billing rows.
SELECT
  date,
  STRFTIME(date, '%Y-%m') AS month,
  CAST(YEAR(date) AS VARCHAR) AS year,
  'GCP' AS provider,
  COALESCE(service_name, 'Unknown') AS service,
  COALESCE(project_id, 'Unknown') AS component,
  SUM(net_cost) AS cost,
  0.0 AS estimated_cost
FROM {{ ref "gcp_costs" }}
GROUP BY ALL
UNION ALL
SELECT
  date,
  month,
  year,
  'MongoDB Atlas' AS provider,
  COALESCE(category, 'Unknown') AS service,
  project_cluster AS component,
  cost,
  0.0 AS estimated_cost
FROM {{ ref "atlas_costs" }}
UNION ALL
SELECT
  date,
  STRFTIME(date, '%Y-%m') AS month,
  CAST(YEAR(date) AS VARCHAR) AS year,
  provider,
  service,
  account_name AS component,
  SUM(net_cost) AS cost,
  0.0 AS estimated_cost
FROM {{ ref "aws_by_account" }}
GROUP BY ALL
UNION ALL
SELECT
  date,
  STRFTIME(date, '%Y-%m') AS month,
  CAST(YEAR(date) AS VARCHAR) AS year,
  provider,
  service,
  account AS component,
  cost,
  estimated_cost
FROM {{ ref "vercel_costs" }}
