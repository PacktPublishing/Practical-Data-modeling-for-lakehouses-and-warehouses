CREATE OR REPLACE FUNCTION omnifin.governance.filter_data_zone(data_zone STRING)
RETURNS BOOLEAN
RETURN CASE
  WHEN data_zone IS NULL         THEN is_account_group_member('compliance_officers')
  WHEN data_zone = 'RESTRICTED'  THEN is_account_group_member('omnifin_platform_readers')
  ELSE TRUE
END;

ALTER TABLE omnifin.business_vault.customer_transaction
  SET ROW FILTER omnifin.governance.filter_data_zone ON (data_zone);