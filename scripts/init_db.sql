CREATE TABLE IF NOT EXISTS accounts (
    account_id VARCHAR(50) PRIMARY KEY,
    account_name VARCHAR(100),
    status VARCHAR(20)
);

CREATE TABLE IF NOT EXISTS transactions (
    transaction_id VARCHAR(50) PRIMARY KEY,
    account_id VARCHAR(50) NOT NULL,
    type VARCHAR(20) NOT NULL,
    amount NUMERIC(15,2) NOT NULL,
    transaction_timestamp TIMESTAMP NOT NULL,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS rejected_transactions (
    id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(50),
    account_id VARCHAR(50),
    type VARCHAR(20),
    amount NUMERIC(15,2),
    transaction_timestamp VARCHAR(100),
    reason TEXT NOT NULL,
    rejected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS data_quality_summary (
    id SERIAL PRIMARY KEY,
    processing_date DATE,
    total_records INTEGER,
    valid_records INTEGER,
    invalid_records INTEGER,
    duplicate_records INTEGER,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO accounts (account_id, account_name, status)
VALUES
('ACC001', 'Raghavan Account', 'ACTIVE'),
('ACC002', 'Savings Account', 'ACTIVE'),
('ACC003', 'Current Account', 'ACTIVE'),
('ACC004', 'Business Account', 'ACTIVE')
ON CONFLICT (account_id) DO NOTHING;