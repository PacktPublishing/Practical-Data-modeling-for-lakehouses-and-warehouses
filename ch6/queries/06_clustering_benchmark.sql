-- Day 7: the clustering benchmark. Dialect: Databricks SQL, on a SQL warehouse.
-- Run it after 00_generate_sample_data.py.
-- It loads thirty nights (2026-12-01 to 2026-12-30), optimizes, then adds one more night (2026-12-31).
-- The results are in system.query.history, which can take a few minutes to show the last queries.
-- Give a value to the three parameters :night_first_hex, :night_middle_hex, and :night_last_hex, from the query that finds them.

DROP SCHEMA IF EXISTS omnifin.bench CASCADE;
DROP SCHEMA IF EXISTS omnifin.bench_predictive_optimization CASCADE;


SET QUERY_TAGS['bench'] = UNSET, QUERY_TAGS['step'] = UNSET, QUERY_TAGS['config'] = UNSET, QUERY_TAGS['query'] = UNSET;

-- create schemas

CREATE SCHEMA IF NOT EXISTS omnifin.bench;
CREATE SCHEMA IF NOT EXISTS omnifin.bench_predictive_optimization;

ALTER SCHEMA omnifin.bench DISABLE PREDICTIVE OPTIMIZATION;

-- create tables

CREATE OR REPLACE TABLE omnifin.bench.sat_transaction_fintech_clustered_by_ldts
CLUSTER BY (load_dts) TBLPROPERTIES ('delta.targetFileSize' = '16mb') AS
SELECT *, hex(transaction_hk) AS transaction_hk_hex
FROM omnifin.raw_vault.sat_transaction_fintech
WHERE load_dts >= TIMESTAMP '2026-12-01' AND load_dts < TIMESTAMP '2026-12-31';

CREATE OR REPLACE TABLE omnifin.bench.sat_transaction_fintech_clustered_by_transaction_hk_hex
CLUSTER BY (transaction_hk_hex) TBLPROPERTIES ('delta.targetFileSize' = '16mb') AS
SELECT *, hex(transaction_hk) AS transaction_hk_hex
FROM omnifin.raw_vault.sat_transaction_fintech
WHERE load_dts >= TIMESTAMP '2026-12-01' AND load_dts < TIMESTAMP '2026-12-31';

CREATE OR REPLACE TABLE omnifin.bench.sat_transaction_fintech_zorder
TBLPROPERTIES ('delta.targetFileSize' = '16mb') AS
SELECT *, hex(transaction_hk) AS transaction_hk_hex
FROM omnifin.raw_vault.sat_transaction_fintech
WHERE load_dts >= TIMESTAMP '2026-12-01' AND load_dts < TIMESTAMP '2026-12-31';

CREATE OR REPLACE TABLE omnifin.bench_predictive_optimization.sat_transaction_fintech_clustered_auto
CLUSTER BY AUTO TBLPROPERTIES ('delta.targetFileSize' = '16mb') AS
SELECT *, hex(transaction_hk) AS transaction_hk_hex
FROM omnifin.raw_vault.sat_transaction_fintech
WHERE load_dts >= TIMESTAMP '2026-12-01' AND load_dts < TIMESTAMP '2026-12-31';

-- optimize tables

SET QUERY_TAGS['bench'] = 'write_path', QUERY_TAGS['step'] = 'initial', QUERY_TAGS['config'] = 'load_dts';   
OPTIMIZE omnifin.bench.sat_transaction_fintech_clustered_by_ldts FULL;

SET QUERY_TAGS['config'] = 'hash_key';
OPTIMIZE omnifin.bench.sat_transaction_fintech_clustered_by_transaction_hk_hex FULL;

SET QUERY_TAGS['config'] = 'zorder'; 
OPTIMIZE omnifin.bench.sat_transaction_fintech_zorder ZORDER BY (transaction_hk_hex);

-- last night inserted

INSERT INTO omnifin.bench.sat_transaction_fintech_clustered_by_ldts
SELECT *, hex(transaction_hk) FROM omnifin.raw_vault.sat_transaction_fintech
WHERE load_dts >= TIMESTAMP '2026-12-31';

INSERT INTO omnifin.bench.sat_transaction_fintech_clustered_by_transaction_hk_hex
SELECT *, hex(transaction_hk) AS transaction_hk_hex FROM omnifin.raw_vault.sat_transaction_fintech
WHERE load_dts >= TIMESTAMP '2026-12-31';

INSERT INTO omnifin.bench.sat_transaction_fintech_zorder
SELECT *, hex(transaction_hk) AS transaction_hk_hex FROM omnifin.raw_vault.sat_transaction_fintech
WHERE load_dts >= TIMESTAMP '2026-12-31';

INSERT INTO omnifin.bench_predictive_optimization.sat_transaction_fintech_clustered_auto
SELECT *, hex(transaction_hk) AS transaction_hk_hex FROM omnifin.raw_vault.sat_transaction_fintech
WHERE load_dts >= TIMESTAMP '2026-12-31';

-- last_insert

SET QUERY_TAGS['step'] = 'last_insert';

SET QUERY_TAGS['config'] = 'load_dts';
OPTIMIZE omnifin.bench.sat_transaction_fintech_clustered_by_ldts;

SET QUERY_TAGS['config'] = 'hash_key';
OPTIMIZE omnifin.bench.sat_transaction_fintech_clustered_by_transaction_hk_hex;

SET QUERY_TAGS['config'] = 'zorder'; 
OPTIMIZE omnifin.bench.sat_transaction_fintech_zorder ZORDER BY (transaction_hk_hex);

-- real query benchmark
with night_last AS 
(SELECT transaction_hk_hex, CAST(load_dts AS DATE) AS night
FROM omnifin.bench.sat_transaction_fintech_clustered_by_transaction_hk_hex
WHERE CAST(load_dts AS DATE) IN (DATE'2026-12-31')
LIMIT 1),
night_middle AS 
(SELECT transaction_hk_hex, CAST(load_dts AS DATE) AS night
FROM omnifin.bench.sat_transaction_fintech_clustered_by_transaction_hk_hex
WHERE CAST(load_dts AS DATE) IN (DATE'2026-12-15')
LIMIT 1),
night_first AS 
(SELECT transaction_hk_hex, CAST(load_dts AS DATE) AS night
FROM omnifin.bench.sat_transaction_fintech_clustered_by_transaction_hk_hex
WHERE CAST(load_dts AS DATE) IN (DATE'2026-12-01')
LIMIT 1)
SELECT * FROM night_first
UNION ALL
SELECT * FROM night_middle
UNION ALL
SELECT * FROM night_last;

-- load_dts

SET use_cached_result = false;
SET QUERY_TAGS['bench'] = 'write_path'; 
SET QUERY_TAGS['config'] = 'load_dts';

SET QUERY_TAGS['query'] = 'incremental';
SELECT count(*), sum(transaction_amount) FROM omnifin.bench.sat_transaction_fintech_clustered_by_ldts
WHERE load_dts >= TIMESTAMP'2026-12-29';          

SET QUERY_TAGS['query'] = 'lookup';
SELECT * FROM omnifin.bench.sat_transaction_fintech_clustered_by_ldts WHERE transaction_hk_hex = :night_first_hex;
SELECT * FROM omnifin.bench.sat_transaction_fintech_clustered_by_ldts WHERE transaction_hk_hex = :night_middle_hex;
SELECT * FROM omnifin.bench.sat_transaction_fintech_clustered_by_ldts WHERE transaction_hk_hex = :night_last_hex;

-- hash_key

SET use_cached_result = false;
SET QUERY_TAGS['bench'] = 'write_path'; 
SET QUERY_TAGS['config'] = 'hash_key';

SET QUERY_TAGS['query'] = 'incremental';
SELECT count(*), sum(transaction_amount) FROM omnifin.bench.sat_transaction_fintech_clustered_by_transaction_hk_hex
WHERE load_dts >= TIMESTAMP'2026-12-29';          

SET QUERY_TAGS['query'] = 'lookup';
SELECT * FROM omnifin.bench.sat_transaction_fintech_clustered_by_transaction_hk_hex WHERE transaction_hk_hex = :night_first_hex;   
SELECT * FROM omnifin.bench.sat_transaction_fintech_clustered_by_transaction_hk_hex WHERE transaction_hk_hex = :night_middle_hex;  
SELECT * FROM omnifin.bench.sat_transaction_fintech_clustered_by_transaction_hk_hex WHERE transaction_hk_hex = :night_last_hex;

-- zorder

SET use_cached_result = false;
SET QUERY_TAGS['bench'] = 'write_path', QUERY_TAGS['config'] = 'zorder';

SET QUERY_TAGS['query'] = 'incremental';
SELECT count(*), sum(transaction_amount) FROM omnifin.bench.sat_transaction_fintech_zorder
WHERE load_dts >= TIMESTAMP'2026-12-29';          

SET QUERY_TAGS['query'] = 'lookup';
SELECT * FROM omnifin.bench.sat_transaction_fintech_zorder WHERE transaction_hk_hex = :night_first_hex;   
SELECT * FROM omnifin.bench.sat_transaction_fintech_zorder WHERE transaction_hk_hex = :night_middle_hex;  
SELECT * FROM omnifin.bench.sat_transaction_fintech_zorder WHERE transaction_hk_hex = :night_last_hex;


-- liquid clustering

SET use_cached_result = false;
SET QUERY_TAGS['bench'] = 'write_path', QUERY_TAGS['config'] = 'auto';

SET QUERY_TAGS['query'] = 'incremental';
SELECT count(*), sum(transaction_amount) FROM omnifin.bench_predictive_optimization.sat_transaction_fintech_clustered_auto
WHERE load_dts >= TIMESTAMP'2026-12-29';          

SET QUERY_TAGS['query'] = 'lookup';
SELECT * FROM omnifin.bench_predictive_optimization.sat_transaction_fintech_clustered_auto WHERE transaction_hk_hex = :night_first_hex;   
SELECT * FROM omnifin.bench_predictive_optimization.sat_transaction_fintech_clustered_auto WHERE transaction_hk_hex = :night_middle_hex;  
SELECT * FROM omnifin.bench_predictive_optimization.sat_transaction_fintech_clustered_auto WHERE transaction_hk_hex = :night_last_hex;

SET QUERY_TAGS['bench'] = UNSET, QUERY_TAGS['step'] = UNSET, QUERY_TAGS['config'] = UNSET, QUERY_TAGS['query'] = UNSET;

-- collect stats

SELECT 
    query_tags['config'] AS layout,
    query_tags['query']  AS query,
    round(avg(read_files))                                                    AS files_read,
    round(100 * avg(pruned_files) / (avg(read_files) + avg(pruned_files)), 1) AS pct_pruned,
    percentile(total_duration_ms, 0.5) / 1000                                 AS seconds
FROM system.query.history 
WHERE query_tags['bench'] = 'write_path'
  AND query_tags['query'] IS NOT NULL
  AND NOT from_result_cache
GROUP BY ALL
ORDER BY layout, query;

-- What each layout costs on the write path, for the last night
SELECT query_tags['config']       AS layout,
       written_files,
       written_bytes,
       total_duration_ms / 1000   AS seconds
FROM system.query.history
WHERE query_tags['bench'] = 'write_path'
  AND query_tags['step']  = 'last_insert'
  AND statement_text ILIKE 'OPTIMIZE%';
