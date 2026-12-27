CREATE SCHEMA IF NOT EXISTS demo.gold;

DROP TABLE IF EXISTS demo.gold.company_summary;

CREATE TABLE demo.gold.company_summary
AS
SELECT country,
       COUNT(*) AS num_companies
  FROM demo.silver.companies
 GROUP BY country;