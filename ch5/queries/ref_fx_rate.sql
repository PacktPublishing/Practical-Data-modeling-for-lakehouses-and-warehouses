CREATE TABLE IF NOT EXISTS omnifin.raw_vault.ref_fx_rate (
  rate_date       DATE           NOT NULL,
  from_currency   STRING         NOT NULL,
  to_currency     STRING         NOT NULL,
  fx_rate         DECIMAL(12,8)  NOT NULL,
  load_dts        TIMESTAMP      NOT NULL,
  record_source   STRING         NOT NULL
)
CLUSTER BY (rate_date)
TBLPROPERTIES ('delta.appendOnly' = 'true');