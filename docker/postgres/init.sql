-- Runs once, when the PostgreSQL volume is created.
-- One database for Airflow metadata, one for the data warehouse.

create user airflow with password 'airflow';
create database airflow owner airflow;

create user fuel with password 'fuel';
create database fuel_dw owner fuel;
