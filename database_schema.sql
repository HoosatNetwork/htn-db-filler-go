-- HTN Database Filler - PostgreSQL Schema
-- This file contains the SQL schema for the HTN blockchain database
-- The application will create these tables automatically on first run

-- Enable required extensions
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- Blocks table
CREATE TABLE IF NOT EXISTS blocks (
    hash VARCHAR(64) PRIMARY KEY,
    accepted_id_merkle_root VARCHAR(64),
    difficulty DOUBLE PRECISION,
    is_chain_block BOOLEAN,
    merge_set_blues_hashes TEXT[],
    merge_set_reds_hashes TEXT[],
    selected_parent_hash VARCHAR(64),
    bits INTEGER,
    blue_score BIGINT,
    blue_work VARCHAR(64),
    daa_score BIGINT,
    hash_merkle_root VARCHAR(64),
    nonce VARCHAR(64),
    parents TEXT[],
    pruning_point VARCHAR(64),
    timestamp TIMESTAMP WITHOUT TIME ZONE,
    utxo_commitment VARCHAR(64),
    version INTEGER,
    created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW()
);

-- Blocks indexes
CREATE INDEX IF NOT EXISTS block_chainblock ON blocks(is_chain_block);
CREATE INDEX IF NOT EXISTS idx_blue_score ON blocks(blue_score);
CREATE INDEX IF NOT EXISTS idx_daa_score ON blocks(daa_score);
CREATE INDEX IF NOT EXISTS idx_blocks_hash ON blocks(hash);

-- Transactions table
CREATE TABLE IF NOT EXISTS transactions (
    subnetwork_id VARCHAR(64),
    transaction_id VARCHAR(64) PRIMARY KEY,
    hash VARCHAR(64),
    mass VARCHAR(64),
    block_hash TEXT[],
    block_time BIGINT,
    is_accepted BOOLEAN DEFAULT FALSE,
    accepting_block_hash VARCHAR(64),
    payload TEXT,
    created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW()
);

-- Transactions indexes
CREATE INDEX IF NOT EXISTS block_time_idx ON transactions(block_time);
CREATE INDEX IF NOT EXISTS idx_accepting_block ON transactions(accepting_block_hash);
CREATE INDEX IF NOT EXISTS idx_block_hash ON transactions USING GIN(block_hash);
CREATE INDEX IF NOT EXISTS idx_tx_id ON transactions(transaction_id);
CREATE INDEX IF NOT EXISTS idx_tx_is_accepted ON transactions(is_accepted);

-- Transaction outputs table
CREATE TABLE IF NOT EXISTS transactions_outputs (
    id BIGSERIAL PRIMARY KEY,
    transaction_id VARCHAR(64),
    index INTEGER,
    amount BIGINT,
    script_public_key TEXT,
    script_public_key_address VARCHAR(255),
    script_public_key_type VARCHAR(64),
    accepting_block_hash VARCHAR(64),
    created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW()
);

-- Transaction outputs indexes
CREATE INDEX IF NOT EXISTS idx_txouts ON transactions_outputs(transaction_id);
CREATE INDEX IF NOT EXISTS idx_txouts_addr ON transactions_outputs(script_public_key_address);
CREATE INDEX IF NOT EXISTS tx_id_and_index ON transactions_outputs(transaction_id, index);
CREATE INDEX IF NOT EXISTS idx_txouts_amount ON transactions_outputs(amount);

-- Transaction inputs table
CREATE TABLE IF NOT EXISTS transactions_inputs (
    id BIGSERIAL PRIMARY KEY,
    transaction_id VARCHAR(64),
    index INTEGER,
    previous_outpoint_hash VARCHAR(64),
    previous_outpoint_index INTEGER,
    signature_script TEXT,
    sig_op_count INTEGER,
    created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW()
);

-- Transaction inputs indexes
CREATE INDEX IF NOT EXISTS idx_txin_prev ON transactions_inputs(previous_outpoint_hash);
CREATE INDEX IF NOT EXISTS idx_txin ON transactions_inputs(transaction_id);
CREATE INDEX IF NOT EXISTS idx_txin_prev_index ON transactions_inputs(previous_outpoint_hash, previous_outpoint_index);

-- Balances table
CREATE TABLE IF NOT EXISTS balances (
    script_public_key_address VARCHAR(255) PRIMARY KEY,
    balance BIGINT DEFAULT 0,
    created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW()
);

-- Balances indexes
CREATE UNIQUE INDEX IF NOT EXISTS balances_address_key ON balances(script_public_key_address);
CREATE INDEX IF NOT EXISTS idx_address ON balances(script_public_key_address);
CREATE INDEX IF NOT EXISTS idx_balance ON balances(balance);

-- Transaction-address mapping table
CREATE TABLE IF NOT EXISTS tx_id_address_mapping (
    id BIGSERIAL PRIMARY KEY,
    transaction_id VARCHAR(64),
    address VARCHAR(255),
    block_time BIGINT,
    created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW(),
    UNIQUE(transaction_id, address)
);

-- Transaction-address mapping indexes
CREATE INDEX IF NOT EXISTS idx_address_block_time ON tx_id_address_mapping(address, block_time);
CREATE INDEX IF NOT EXISTS idx_block_time_mapping ON tx_id_address_mapping(block_time);
CREATE INDEX IF NOT EXISTS idx_tx_id_mapping ON tx_id_address_mapping(transaction_id);
CREATE INDEX IF NOT EXISTS idx_tx_id_address_mapping ON tx_id_address_mapping(transaction_id);

-- Variables table (key-value store)
CREATE TABLE IF NOT EXISTS vars (
    key VARCHAR(255) PRIMARY KEY,
    value TEXT
);

-- Variables indexes
CREATE INDEX IF NOT EXISTS idx_vars_key ON vars(key);

-- Function to create a temp table for batch operations
CREATE OR REPLACE FUNCTION create_temp_table(table_name TEXT, columns TEXT)
RETURNS VOID AS $$
BEGIN
    EXECUTE format('CREATE TEMP TABLE %I (%s) ON COMMIT DROP', table_name, columns);
END;
$$ LANGUAGE plpgsql;

-- View for block statistics
CREATE OR REPLACE VIEW block_stats AS
SELECT 
    COUNT(*) as total_blocks,
    MAX(blue_score) as highest_blue_score,
    MAX(daa_score) as highest_daa_score,
    MAX(timestamp) as latest_timestamp
FROM blocks;

-- View for transaction statistics
CREATE OR REPLACE VIEW transaction_stats AS
SELECT 
    COUNT(*) as total_transactions,
    COUNT(DISTINCT transaction_id) as unique_transactions,
    COUNT(*) FILTER (WHERE is_accepted = true) as accepted_transactions,
    COUNT(*) FILTER (WHERE is_accepted = false) as rejected_transactions,
    MAX(block_time) as latest_block_time
FROM transactions;

-- View for address statistics
CREATE OR REPLACE VIEW address_stats AS
SELECT 
    COUNT(DISTINCT script_public_key_address) as unique_addresses,
    SUM(balance) as total_balance,
    AVG(balance) as avg_balance,
    MAX(balance) as max_balance
FROM balances;

-- Materialized view for performance metrics (refresh manually)
CREATE MATERIALIZED VIEW IF NOT EXISTS performance_metrics AS
SELECT 
    DATE_TRUNC('hour', NOW()) as hour,
    (SELECT COUNT(*) FROM blocks) as blocks_count,
    (SELECT COUNT(*) FROM transactions) as transactions_count,
    (SELECT COUNT(*) FROM balances) as addresses_count
WITH DATA;

-- Comment on tables
COMMENT ON TABLE blocks IS 'Blockchain blocks with metadata and scores';
COMMENT ON TABLE transactions IS 'All transactions in the blockchain';
COMMENT ON TABLE transactions_outputs IS 'Transaction outputs (UTXOs)';
COMMENT ON TABLE transactions_inputs IS 'Transaction inputs (spent outputs)';
COMMENT ON TABLE balances IS 'Current balances for all addresses';
COMMENT ON TABLE tx_id_address_mapping IS 'Mapping between transactions and addresses';
COMMENT ON TABLE vars IS 'Key-value storage for application state';
