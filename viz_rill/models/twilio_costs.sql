-- Twilio cost per UTC day and service (DuckDB mode only), from twilio_usage_raw (Usage Records API, USD): the
-- usage categories that do not overlap, plus "Other" = the day's total (totalprice) minus those, so the services
-- add up to the total. Days with no cost and no usage in a category are left out. Today's row is partial until
-- the next load.
WITH raw AS (
  SELECT * FROM {{ ref "twilio_usage_raw" }}
)

SELECT date, 'Twilio' AS provider, service, category, cost, usage, usage_unit
FROM raw
WHERE category <> 'totalprice' AND (cost <> 0 OR usage <> 0)

UNION ALL

SELECT
  date,
  'Twilio' AS provider,
  'Other' AS service,
  'other' AS category,
  SUM(CASE WHEN category = 'totalprice' THEN cost ELSE -cost END) AS cost,
  NULL AS usage,
  NULL AS usage_unit
FROM raw
GROUP BY date
