# Chapter 6 scripts

These are the queries from Chapter 6, in the order you meet them in the book. Anything with `snowflake` in the name goes to Snowflake. The rest is for Databricks, apart from `14`, which belongs in a dbt project.

## Start here

Run `00_generate_sample_data.py` on Databricks. It creates the `omnifin` catalog and loads 6.4 million fintech transactions, about a thousandth of what OmniFin has. Free Edition is enough.

Careful if you already have an `omnifin` catalog: `00` drops `sat_transaction_fintech` and `customer_transaction` before it creates them again, and `06` does the same with its two benchmark schemas.

Once the data is there, you can run:

- `03_table_history.py` to see what every nightly rebuild wrote
- `05_transaction_versions.sql` to count the versions of each transaction. You'll only get one per transaction, because the sample data has no status changes. The script also creates the status satellite.
- `06_clustering_benchmark.sql` for the clustering benchmark. Run it on a SQL warehouse, one block at a time. Halfway through, a query returns three hash keys, and the lookups after it ask you for them.
- `16_fraud_micromart_streaming.py` for the fraud micromart. Free Edition refuses the one-minute trigger, so replace it with `.trigger(availableNow=True)`.

Your numbers won't be exactly the ones in the book, since the amounts and times are random.

## Queries on your own account

These read the system views, so they show your jobs and your costs, not OmniFin's. Change the job ID, database, warehouse, or query tag first.

- `01_job_task_durations.sql`: how long each task of a job took
- `02_merge_duration_snowflake.sql`: how long yesterday's merges took
- `04_payload_usage.sql`: who reads the payload column, and which fields
- `07_merge_history_snowflake.sql`: rows, duration, and estimated credits of each merge
- `13_automatic_clustering_snowflake.sql`: what Automatic Clustering costs you
- `17_cost_ledger.sql` and `18_cost_ledger_snowflake.sql`: yesterday's costs on each platform

An empty result usually means that you don't have the privileges, or that nothing ran recently. The Snowflake views can also be a few hours late.

## The rest

`08`, `09`, and `10` build `customer_transaction`: first the bridge, then the old full rebuild, then the incremental merge that replaces it. They need Raw Vault and Business Vault tables from Chapters 2, 4, and 5, and the sample data doesn't include those. `15_streaming_fintech_satellites.py` needs the Kafka landing table from Chapter 4.

`11_transaction_lag.sql` only looks at the last 30 days. The sample data stops on December 31, 2026, so it will probably return nothing.

`12_fact_transaction_dbt_snowflake.sql` and `14_exposure_finance_dbt.yml` are for your own dbt project. The model in `12` is cut short, as in the book: put your own columns where you see `...`.
