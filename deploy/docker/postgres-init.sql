-- Isolate each Blinkut microservice into its own logical PostgreSQL database.
CREATE DATABASE inventory_db;
CREATE DATABASE checkout_db;
CREATE DATABASE catalog_db;
