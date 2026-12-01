-- Disposable GitHub-hosted PostgreSQL service, with fixture-only passwords.
CREATE ROLE crypto_quant_owner LOGIN PASSWORD 'ci-owner-only'
    NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
CREATE ROLE crypto_quant_reader LOGIN PASSWORD 'ci-reader-only'
    NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
CREATE DATABASE crypto_quant_dev OWNER crypto_quant_owner TEMPLATE template0;
\connect crypto_quant_dev
REVOKE ALL ON DATABASE crypto_quant_dev FROM PUBLIC;
GRANT CONNECT ON DATABASE crypto_quant_dev TO crypto_quant_reader;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
SET ROLE crypto_quant_owner;
CREATE SCHEMA state AUTHORIZATION crypto_quant_owner;
CREATE SCHEMA serving AUTHORIZATION crypto_quant_owner;
REVOKE ALL ON SCHEMA state, serving FROM PUBLIC;
GRANT USAGE ON SCHEMA serving TO crypto_quant_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT SELECT ON TABLES TO crypto_quant_reader;
