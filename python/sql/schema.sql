-- Base partitioned invoices table
CREATE TABLE IF NOT EXISTS invoices (
    id UUID NOT NULL,
    customer_id UUID NOT NULL,
    invoice_no VARCHAR(64) NOT NULL,
    total_amount NUMERIC(12, 2) NOT NULL,
    net_amount NUMERIC(12, 2) DEFAULT NULL,
    tax_amount NUMERIC(12, 2) DEFAULT NULL,
    currency VARCHAR(3) NOT NULL DEFAULT 'TRY',
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    items JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (id)
) PARTITION BY HASH (id);
