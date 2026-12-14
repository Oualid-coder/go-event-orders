-- Local development only: one database and one role per service on a single
-- PostgreSQL instance. A service can only log into its own database, which
-- makes the "no shared database" rule enforceable (see docs/adr/0005).
-- These passwords are local placeholders, not secrets.
CREATE ROLE orders LOGIN PASSWORD 'orders';
CREATE ROLE payments LOGIN PASSWORD 'payments';
CREATE ROLE activations LOGIN PASSWORD 'activations';

CREATE DATABASE orders OWNER orders;
CREATE DATABASE payments OWNER payments;
CREATE DATABASE activations OWNER activations;

REVOKE CONNECT ON DATABASE orders, payments, activations FROM PUBLIC;
