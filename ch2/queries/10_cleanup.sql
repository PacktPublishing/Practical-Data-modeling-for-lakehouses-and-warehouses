-- Removes everything that this chapter created. The other chapters don't need it.
-- CASCADE drops the schemas and the tables of this catalog, and nothing outside it.
DROP CATALOG IF EXISTS practical_data_modeling_ch2 CASCADE;
