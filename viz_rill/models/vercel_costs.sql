-- Vercel (v0) cost per UTC day (DuckDB mode only), from the files written by
-- pipelines/vercel_v0_billing_pipeline.py (App Studio's v0 billing endpoint). App Studio is Vercel's only user.
-- estimated_cost is the part of cost App Studio estimated (days the V0 API has no data for); status is
-- provisional for the newest days, which App Studio fetches again once after 3 days.
SELECT * FROM read_parquet('data/vercel_costs/*.parquet', union_by_name = true)
