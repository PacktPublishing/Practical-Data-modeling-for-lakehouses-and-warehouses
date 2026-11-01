CREATE TABLE IF NOT EXISTS omnifin.business_vault.sat_transaction_fx (
  transaction_hk          BINARY        NOT NULL,
  load_dts                TIMESTAMP     NOT NULL,
  applied_dts             TIMESTAMP     NOT NULL,
  record_source           STRING        NOT NULL,
  rate_date               DATE          NOT NULL,
  fx_rate_to_eur          DECIMAL(18,8) NOT NULL,
  transaction_amount_eur  DECIMAL(18,4) NOT NULL
)
CLUSTER BY (load_dts);