-- AWS cost per day, service and usage type (with usage quantity) (DuckDB mode only), from the Cost Explorer files
-- written by pipelines/aws_cost_explorer_pipeline.py.
-- provider is always "AWS"; Vercel, bought through AWS Marketplace, is left out (it has its own loader).
-- net_cost is after credits and discounts; estimated marks days AWS has not finalised yet.
SELECT * FROM read_parquet('data/aws_costs/by_usage_type/*.parquet', union_by_name = true)
