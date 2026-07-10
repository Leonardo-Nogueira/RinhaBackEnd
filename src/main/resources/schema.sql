CREATE TABLE IF NOT EXISTS payments (
    correlation_id UUID PRIMARY KEY,
    amount NUMERIC(15, 2) NOT NULL,
    status VARCHAR(20) NOT NULL,
    requested_at TIMESTAMP NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_payments_status ON payments (status);
CREATE INDEX IF NOT EXISTS idx_payments_requested_at ON payments (requested_at);

CREATE TABLE IF NOT EXISTS gateway_health (
    gateway VARCHAR(10) PRIMARY KEY,
    is_healthy BOOLEAN NOT NULL,
    delay INTEGER NOT NULL,
    updated_at TIMESTAMP NOT NULL
);
