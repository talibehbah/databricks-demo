CREATE SCHEMA IF NOT EXISTS demo.bronze;

DROP TABLE IF EXISTS demo.bronze.companies;

CREATE TABLE demo.bronze.companies
AS
SELECT company_name, founded_date, country
  FROM read_files('/Volumes/demo/bronze/landing/companies',
                  format => 'csv',
                  header => true);