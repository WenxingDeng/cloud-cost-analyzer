-- Twilio usage records per UTC day and category (DuckDB mode only), as written by
-- pipelines/twilio_usage_pipeline.py: the day's total (category totalprice) and categories that do not overlap.
-- Kept as its own single-source model so Rill resolves the data/ path.
SELECT * FROM read_parquet('data/twilio_costs/*.parquet', union_by_name = true)
