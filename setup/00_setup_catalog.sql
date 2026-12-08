-- Estrutura inicial do projeto no Unity Catalog.
-- Execute este arquivo uma vez antes de rodar o Job.

CREATE CATALOG IF NOT EXISTS clima;

CREATE SCHEMA IF NOT EXISTS clima.bronze;
CREATE SCHEMA IF NOT EXISTS clima.silver;
CREATE SCHEMA IF NOT EXISTS clima.gold;

CREATE VOLUME IF NOT EXISTS clima.bronze.landing;
