-- PostgreSQL initialization script for Payments Data Platform
-- Creates both payments_warehouse and airflow databases

-- Create the payments_warehouse database (handled by POSTGRES_DB)

-- Create the airflow database
CREATE DATABASE airflow;

-- Create airflow user with password
CREATE USER airflow WITH PASSWORD 'airflow';

-- Grant privileges on airflow database
GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow;

-- Connect to airflow database and create tables
\c airflow;

-- Basic Airflow tables (simplified for this demo)
-- In a real deployment, Airflow would handle its own schema creation
-- For now, we'll just ensure the database exists and is accessible

-- Grant schema privileges
GRANT ALL ON SCHEMA public TO airflow;

-- Connect back to payments_warehouse for our application schema
\c payments_warehouse;

-- Create payments_user (handled by POSTGRES_USER)

-- Now run the payments warehouse schema
\i init.sql
