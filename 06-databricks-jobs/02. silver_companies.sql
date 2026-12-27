CREATE SCHEMA IF NOT EXISTS demo.silver;

DROP TABLE IF EXISTS demo.silver.companies;

CREATE TABLE demo.silver.companies
  (company_id   BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),
   company_name STRING,
   founded_date DATE,
   founded_year INT GENERATED ALWAYS AS (YEAR(founded_date)),
   country      STRING);

INSERT INTO demo.silver.companies
(company_name, founded_date, country)
SELECT company_name,
       founded_date,
       country
  FROM demo.bronze.companies;