# Chapter 6: performance and cost-aware modeling

The scripts are numbered in the order of the chapter. Not all of them can run on a new account, so check the last column first.
Scripts with `snowflake` in their name are for Snowflake. The others are for Databricks, except `14`, which is a dbt file.

| Script | What it does | Can you run it? |
| --- | --- | --- |
| `00_generate_sample_data.py` | Creates the sample data, 1,000 times smaller than OmniFin's | Yes. **Run it first** |
| `01_job_task_durations.sql` | Duration of each task of a job | On your own jobs |
| `02_merge_duration_snowflake.sql` | Duration of the last merges | On your own queries |
| `03_table_history.py` | What each nightly rebuild wrote | Yes, with the sample data |
| `04_payload_usage.sql` | Day 1: who reads the payload, and which fields | On your own queries |
| `05_transaction_versions.sql` | Day 4: versions per transaction, and the status satellite | Yes, with the sample data |
| `06_clustering_benchmark.sql` | Day 7: the four layouts, compared | Yes, with the sample data |
| `07_merge_history_snowflake.sql` | Size, duration, and credits of each merge | On your own queries |
| `08_bridge_customer_account.sql` | Who held each account, and when | Needs the tables of Chapters 2, 4, and 5 |
| `09_customer_transaction_full_rebuild.sql` | The nightly full rebuild | Needs the tables of Chapters 2, 4, and 5 |
| `10_customer_transaction_incremental_merge.sql` | The incremental load that replaces it | Needs the tables of Chapters 2, 4, and 5 |
| `11_transaction_lag.sql` | How late transactions still change | With recent data only |
| `12_fact_transaction_dbt_snowflake.sql` | The bounded merge, as a dbt model | Excerpt, for your own dbt project |
| `13_automatic_clustering_snowflake.sql` | Credits of Automatic Clustering | On your own tables |
| `14_exposure_finance_dbt.yml` | A consumer declared in dbt | Excerpt, for your own dbt project |
| `15_streaming_fintech_satellites.py` | One stream that loads two satellites | Needs the landing table of Chapter 4 |
| `16_fraud_micromart_streaming.py` | The fraud micromart, updated every minute | Yes, with the sample data. On Free Edition, change the trigger first |
| `17_cost_ledger.sql` | The cost ledger, and the costs of Databricks | On your own usage |
| `18_cost_ledger_snowflake.sql` | The costs of Snowflake, in credits | On your own usage |
