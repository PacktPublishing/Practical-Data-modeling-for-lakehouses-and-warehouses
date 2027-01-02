{# The bounded merge of fact_transaction. A dbt model for Snowflake: models/information_mart/fact_transaction.sql #}
{# This is an excerpt: replace the line with three dots with the other columns of customer_transaction. #}
{% set window_start %}
  TO_NUMBER(TO_CHAR(DATEADD(day, -{{ var('fact_txn_window_days', 35) }},
                            CURRENT_DATE()), 'YYYYMMDD'))
{% endset %}

{{ config(
    materialized           = 'incremental',
    incremental_strategy   = 'merge',
    unique_key             = 'transaction_id',
    on_schema_change       = 'fail',
    cluster_by             = ['date_id', 'transaction_type'],
    snowflake_warehouse    = 'WH_INFOMART_LOAD_M',
    query_tag              = 'dbt_fact_transaction',
    incremental_predicates = ["DBT_INTERNAL_DEST.date_id >= " ~ window_start]
) }}

WITH changed AS (
  SELECT bv.transaction_id,
         TO_NUMBER(TO_CHAR(bv.value_date, 'YYYYMMDD')) AS date_id,
         bv.transaction_type,
         ...
         bv.record_valid_flag,
         bv._bv_loaded_at
  FROM {{ source('business_vault', 'customer_transaction') }} bv
  {% if is_incremental() %}
  WHERE bv._bv_loaded_at > (SELECT MAX(_bv_loaded_at) FROM {{ this }})
  {% endif %}
)
SELECT * FROM changed
{% if is_incremental() %}
WHERE date_id >= {{ window_start }}
{% endif %}
