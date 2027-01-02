-- The direct costs of Snowflake for yesterday, in credits. Dialect: Snowflake SQL.
-- The view can be several hours late.
SELECT   DATEADD(day, -1, CURRENT_DATE())                    AS usage_date,
         COALESCE(NULLIF(query_tag, ''), warehouse_name)     AS consumer,
         warehouse_name                                      AS cost_owner,
         'SNOWFLAKE'                                         AS platform,
         warehouse_name                                      AS source_object,
         'DIRECT'                                            AS cost_type,
         SUM(credits_attributed_compute
             + COALESCE(credits_used_query_acceleration, 0)) AS credits
  FROM snowflake.account_usage.query_attribution_history
  WHERE start_time >= DATEADD(day, -1, CURRENT_DATE())
    AND start_time <  CURRENT_DATE()
  GROUP BY ALL;
