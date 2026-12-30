-- Runs once, when the postgres volume is created: Airflow's metadata lives in its own database,
-- next to the Kestrel warehouse (database "kestrel"), on the same server.
CREATE DATABASE airflow OWNER kestrel;
