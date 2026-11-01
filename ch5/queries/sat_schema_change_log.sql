CREATE TABLE IF NOT EXISTS omnifin.governance.sat_schema_change_log (
  object_name    STRING    NOT NULL,
  field_path     STRING    NOT NULL,
  change_type    STRING    NOT NULL,
  old_type       STRING,
  new_type       STRING,
  compatibility  STRING    NOT NULL,
  visibility     STRING    NOT NULL,
  applied_dts    TIMESTAMP NOT NULL,
  load_dts       TIMESTAMP NOT NULL,
  record_source  STRING    NOT NULL
)
CLUSTER BY (object_name)
TBLPROPERTIES ('delta.appendOnly' = 'true');


INSERT INTO omnifin.governance.sat_schema_change_log
WITH baseline AS (
  SELECT field_path, field_type
  FROM omnifin.governance.schema_baseline
  WHERE object_name = 'omnifin.landing.kafka_transaction'
),
observed AS (
  SELECT x.field_path,
         schema_of_variant_agg(x.value) AS observed_type,
         min(CASE WHEN b.field_type IS NULL OR x.shape <> b.field_type
                  THEN x.landing_ts END) AS first_seen_dts
  FROM (
    SELECT e.key                      AS field_path,
           e.value,
           schema_of_variant(e.value) AS shape,
           t._landing_ts              AS landing_ts
    FROM omnifin.landing.kafka_transaction t,
         LATERAL variant_explode(t.payload) AS e
    WHERE t._landing_ts >= current_timestamp() - INTERVAL 1 HOUR
  ) AS x
  LEFT JOIN baseline b ON b.field_path = x.field_path
  GROUP BY x.field_path
),
diff AS (
  SELECT coalesce(o.field_path, b.field_path) AS field_path,
         CASE WHEN b.field_path IS NULL THEN 'NEW_FIELD'
              WHEN o.field_path IS NULL THEN 'MISSING_FIELD'
              ELSE 'TYPE_CHANGE' END       AS change_type,
         b.field_type                      AS old_type,
         o.observed_type                   AS new_type,
         coalesce(o.first_seen_dts, current_timestamp() - INTERVAL 1 HOUR) AS applied_dts
  FROM observed o
  FULL OUTER JOIN baseline b ON o.field_path = b.field_path
  WHERE b.field_path IS NULL OR o.field_path IS NULL
     OR o.observed_type <> b.field_type
)
SELECT 'omnifin.landing.kafka_transaction', d.field_path, d.change_type,
       d.old_type, d.new_type,
       CASE WHEN d.change_type = 'NEW_FIELD' THEN 'COMPATIBLE' ELSE 'BREAKING' END,
       CASE WHEN d.field_path IN ('transaction_ref', 'status_timestamp')
            THEN 'LOUD' ELSE 'SILENT' END,
       d.applied_dts, current_timestamp(), 'DRIFT_JOB'
FROM diff d
WHERE NOT EXISTS (
  SELECT 1 FROM omnifin.governance.sat_schema_change_log l
  WHERE l.object_name = 'omnifin.landing.kafka_transaction'
    AND l.field_path  = d.field_path
    AND l.new_type    <=> d.new_type
);