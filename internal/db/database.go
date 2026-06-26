// Package db provides database connectivity and operations
package db

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/HoosatNetwork/htn-db-filler-go/internal/config"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"go.uber.org/zap"
)

var (
	logger *zap.Logger
	db     *sqlx.DB
)

// Block represents a block in the database
type Block struct {
	Hash                 string    `db:"hash"`
	AcceptedIDMerkleRoot string    `db:"accepted_id_merkle_root"`
	Difficulty           float64   `db:"difficulty"`
	IsChainBlock         bool      `db:"is_chain_block"`
	MergeSetBluesHashes  []string  `db:"merge_set_blues_hashes"`
	MergeSetRedsHashes   []string  `db:"merge_set_reds_hashes"`
	SelectedParentHash   string    `db:"selected_parent_hash"`
	Bits                 int       `db:"bits"`
	BlueScore            int64     `db:"blue_score"`
	BlueWork             string    `db:"blue_work"`
	DAAScore             int64     `db:"daa_score"`
	HashMerkleRoot       string    `db:"hash_merkle_root"`
	Nonce                string    `db:"nonce"`
	Parents              []string  `db:"parents"`
	PruningPoint         string    `db:"pruning_point"`
	Timestamp            time.Time `db:"timestamp"`
	UTXOCommitment       string    `db:"utxo_commitment"`
	Version              int       `db:"version"`
}

// Transaction represents a transaction in the database
type Transaction struct {
	SubnetworkID       string         `db:"subnetwork_id"`
	TransactionID      string         `db:"transaction_id"`
	Hash               string         `db:"hash"`
	Mass               string         `db:"mass"`
	BlockHash          []string       `db:"block_hash"`
	BlockTime          int64          `db:"block_time"`
	IsAccepted         bool           `db:"is_accepted"`
	AcceptingBlockHash sql.NullString `db:"accepting_block_hash"`
	Payload            sql.NullString `db:"payload"`
}

// TransactionOutput represents a transaction output in the database
type TransactionOutput struct {
	ID                 int64          `db:"id"`
	TransactionID      string         `db:"transaction_id"`
	Index              int            `db:"index"`
	Amount             int64          `db:"amount"`
	ScriptPublicKey    string         `db:"script_public_key"`
	Address            sql.NullString `db:"script_public_key_address"`
	ScriptType         sql.NullString `db:"script_public_key_type"`
	AcceptingBlockHash sql.NullString `db:"accepting_block_hash"`
}

// TransactionInput represents a transaction input in the database
type TransactionInput struct {
	ID                    int64  `db:"id"`
	TransactionID         string `db:"transaction_id"`
	Index                 int    `db:"index"`
	PreviousOutpointHash  string `db:"previous_outpoint_hash"`
	PreviousOutpointIndex int    `db:"previous_outpoint_index"`
	SignatureScript       string `db:"signature_script"`
	SigOpCount            int    `db:"sig_op_count"`
}

// Balance represents an address balance in the database
type Balance struct {
	Address string `db:"script_public_key_address"`
	Balance int64  `db:"balance"`
}

// TxAddrMapping represents the transaction-address mapping
type TxAddrMapping struct {
	ID            int64  `db:"id"`
	TransactionID string `db:"transaction_id"`
	Address       string `db:"address"`
	BlockTime     int64  `db:"block_time"`
}

// Variable represents a key-value pair for application state
type Variable struct {
	Key   string `db:"key"`
	Value string `db:"value"`
}

// Init initializes the database connection
func Init() (*sqlx.DB, error) {
	logger, _ = zap.NewProduction()

	cfg := config.Get()

	sqlURI := cfg.SQLURI

	// Handle special characters (e.g. # in password)
	if strings.Contains(sqlURI, "#") && !strings.Contains(sqlURI, "%23") {
		sqlURI = strings.ReplaceAll(sqlURI, "#", "%23")
		logger.Info("URL-encoding # in database connection string")
	}

	// Ensure sslmode for local/dev connections
	if !strings.Contains(sqlURI, "sslmode=") {
		separator := "?"
		if strings.Contains(sqlURI, "?") {
			separator = "&"
		}
		sqlURI = sqlURI + separator + "sslmode=disable"
		logger.Info("Adding sslmode=disable to database connection string")
	}

	logger.Info("Database connection string", zap.String("uri", sqlURI))

	conn, err := sqlx.Connect("postgres", sqlURI)
	if err != nil {
		logger.Error("Failed to connect to database", zap.Error(err))
		return nil, err
	}

	// Connection pool settings
	conn.SetMaxOpenConns(80)
	conn.SetMaxIdleConns(40)
	conn.SetConnMaxLifetime(10 * time.Minute)
	conn.SetConnMaxIdleTime(2 * time.Minute)

	if err := conn.Ping(); err != nil {
		logger.Error("Failed to ping database", zap.Error(err))
		return nil, err
	}

	db = conn
	logger.Info("Database connected successfully")
	return conn, nil
}

// GetDB returns the database connection
func GetDB() *sqlx.DB {
	return db
}

// Close closes the database connection
func Close() error {
	if db != nil {
		return db.Close()
	}
	return nil
}

// EnsureTables creates the necessary database tables (aligned with current schema)
func EnsureTables(ctx context.Context) error {
	timeoutCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	ctx = timeoutCtx

	// Test connection
	var test int
	if err := db.GetContext(ctx, &test, "SELECT 1"); err != nil {
		logger.Error("Database connection test failed", zap.Error(err))
		return fmt.Errorf("database connection test failed: %w", err)
	}
	logger.Info("Database connection test passed")

	// Quick check if tables exist
	var tableCount int
	if err := db.GetContext(ctx, &tableCount,
		`SELECT COUNT(*) FROM information_schema.tables 
		 WHERE table_schema = 'public' AND table_name IN 
		 ('blocks','transactions','transactions_outputs','transactions_inputs',
		  'balances','tx_id_address_mapping','vars')`); err != nil {
		logger.Warn("Could not check existing tables", zap.Error(err))
	} else if tableCount >= 7 {
		logger.Info("All database tables already exist", zap.Int("count", tableCount))
		return nil
	}

	queries := []string{
		`CREATE TABLE IF NOT EXISTS blocks (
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
		)`,
		`CREATE INDEX IF NOT EXISTS block_chainblock ON blocks(is_chain_block)`,
		`CREATE INDEX IF NOT EXISTS idx_blue_score ON blocks(blue_score)`,
		`CREATE INDEX IF NOT EXISTS idx_daa_score ON blocks(daa_score)`,

		`CREATE TABLE IF NOT EXISTS transactions (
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
		)`,
		`CREATE INDEX IF NOT EXISTS block_time_idx ON transactions(block_time)`,
		`CREATE INDEX IF NOT EXISTS idx_accepting_block ON transactions(accepting_block_hash)`,
		`CREATE INDEX IF NOT EXISTS idx_block_hash ON transactions USING GIN(block_hash)`,

		`CREATE TABLE IF NOT EXISTS transactions_outputs (
			id BIGSERIAL PRIMARY KEY,
			transaction_id VARCHAR(64),
			index INTEGER,
			amount BIGINT,
			script_public_key TEXT,
			script_public_key_address VARCHAR(255),
			script_public_key_type VARCHAR(64),
			accepting_block_hash VARCHAR(64),
			created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW()
		)`,
		`CREATE INDEX IF NOT EXISTS idx_txouts ON transactions_outputs(transaction_id)`,
		`CREATE INDEX IF NOT EXISTS idx_txouts_addr ON transactions_outputs(script_public_key_address)`,
		`CREATE INDEX IF NOT EXISTS tx_id_and_index ON transactions_outputs(transaction_id, index)`,

		`CREATE TABLE IF NOT EXISTS transactions_inputs (
			id BIGSERIAL PRIMARY KEY,
			transaction_id VARCHAR(64),
			index INTEGER,
			previous_outpoint_hash VARCHAR(64),
			previous_outpoint_index INTEGER,
			signature_script TEXT,
			sig_op_count INTEGER,
			created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW()
		)`,
		`CREATE INDEX IF NOT EXISTS idx_txin_prev ON transactions_inputs(previous_outpoint_hash)`,
		`CREATE INDEX IF NOT EXISTS idx_txin ON transactions_inputs(transaction_id)`,

		`CREATE TABLE IF NOT EXISTS balances (
			script_public_key_address VARCHAR(255) PRIMARY KEY,
			balance BIGINT DEFAULT 0,
			created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW(),
			updated_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW()
		)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS balances_address_key ON balances(script_public_key_address)`,
		`CREATE INDEX IF NOT EXISTS idx_address ON balances(script_public_key_address)`,
		`CREATE INDEX IF NOT EXISTS idx_balance ON balances(balance)`,

		`CREATE TABLE IF NOT EXISTS tx_id_address_mapping (
			id BIGSERIAL PRIMARY KEY,
			transaction_id VARCHAR(64),
			address VARCHAR(255),
			block_time BIGINT,
			created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW(),
			UNIQUE(transaction_id, address)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_address_block_time ON tx_id_address_mapping(address, block_time)`,
		`CREATE INDEX IF NOT EXISTS idx_block_time ON tx_id_address_mapping(block_time)`,
		`CREATE INDEX IF NOT EXISTS idx_tx_id ON tx_id_address_mapping(transaction_id)`,

		`CREATE TABLE IF NOT EXISTS vars (
			key VARCHAR(255) PRIMARY KEY,
			value TEXT
		)`,
	}

	logger.Info("Ensuring database tables", zap.Int("count", len(queries)))
	for i, query := range queries {
		name := "unknown"
		if strings.HasPrefix(query, "CREATE TABLE") {
			parts := strings.Fields(query)
			for j, p := range parts {
				if p == "EXISTS" && j+1 < len(parts) {
					name = parts[j+1]
					break
				}
			}
		}
		logger.Info("Executing schema query", zap.Int("num", i+1), zap.String("name", name))
		if _, err := db.ExecContext(ctx, query); err != nil {
			logger.Error("Failed to create schema item", zap.Int("index", i), zap.Error(err))
			return err
		}
	}

	logger.Info("Database tables ensured successfully")
	return nil
}

// GetBlockByHash retrieves a block by its hash (non-array columns only)
func GetBlockByHash(ctx context.Context, hash string) (*Block, error) {
	query := `SELECT hash, accepted_id_merkle_root, difficulty, is_chain_block, 
			selected_parent_hash, bits, blue_score, blue_work, daa_score, 
			hash_merkle_root, nonce, pruning_point, timestamp, utxo_commitment, version 
		FROM blocks WHERE hash = $1`
	block := &Block{}
	err := db.GetContext(ctx, block, query, hash)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return block, nil
}

// GetBlocksByHashes retrieves multiple blocks
func GetBlocksByHashes(ctx context.Context, hashes []string) ([]*Block, error) {
	if len(hashes) == 0 {
		return nil, nil
	}
	placeholders := make([]string, len(hashes))
	args := make([]interface{}, len(hashes))
	for i, h := range hashes {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
		args[i] = h
	}
	query := fmt.Sprintf(`SELECT hash, accepted_id_merkle_root, difficulty, is_chain_block, 
			selected_parent_hash, bits, blue_score, blue_work, daa_score, 
			hash_merkle_root, nonce, pruning_point, timestamp, utxo_commitment, version 
		FROM blocks WHERE hash IN (%s)`, strings.Join(placeholders, ","))
	blocks := []*Block{}
	err := db.SelectContext(ctx, &blocks, query, args...)
	if err != nil {
		return nil, err
	}
	return blocks, nil
}

// InsertBlock inserts a block
func InsertBlock(ctx context.Context, block *Block) error {
	query := `INSERT INTO blocks (
		hash, accepted_id_merkle_root, difficulty, is_chain_block,
		merge_set_blues_hashes, merge_set_reds_hashes, selected_parent_hash,
		bits, blue_score, blue_work, daa_score, hash_merkle_root, nonce,
		parents, pruning_point, timestamp, utxo_commitment, version
	) VALUES (
		$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18
	)`

	_, err := db.ExecContext(ctx, query,
		block.Hash,
		block.AcceptedIDMerkleRoot,
		block.Difficulty,
		block.IsChainBlock,
		pq.Array(block.MergeSetBluesHashes),
		pq.Array(block.MergeSetRedsHashes),
		block.SelectedParentHash,
		block.Bits,
		block.BlueScore,
		block.BlueWork,
		block.DAAScore,
		block.HashMerkleRoot,
		block.Nonce,
		pq.Array(block.Parents),
		block.PruningPoint,
		block.Timestamp,
		block.UTXOCommitment,
		block.Version,
	)
	return err
}

// InsertBlocks inserts multiple blocks
func InsertBlocks(ctx context.Context, blocks []*Block) error {
	if len(blocks) == 0 {
		return nil
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	for _, block := range blocks {
		if err := InsertBlock(ctx, block); err != nil {
			logger.Error("Failed to insert block", zap.String("hash", block.Hash), zap.Error(err))
			return err
		}
	}
	return tx.Commit()
}

// GetHighestBlock retrieves the tip block
func GetHighestBlock(ctx context.Context) (*Block, error) {
	query := `SELECT hash, accepted_id_merkle_root, difficulty, is_chain_block, 
			selected_parent_hash, bits, blue_score, blue_work, daa_score, 
			hash_merkle_root, nonce, pruning_point, timestamp, utxo_commitment, version 
		FROM blocks ORDER BY blue_score DESC, timestamp DESC LIMIT 1`
	block := &Block{}
	err := db.GetContext(ctx, block, query)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return block, nil
}

// GetVariable retrieves a variable
func GetVariable(ctx context.Context, key string) (string, error) {
	query := `SELECT value FROM vars WHERE key = $1`
	var value string
	err := db.GetContext(ctx, &value, query, key)
	if err != nil {
		if err == sql.ErrNoRows {
			return "", nil
		}
		return "", err
	}
	return value, nil
}

// SetVariable sets a variable
func SetVariable(ctx context.Context, key, value string) error {
	query := `INSERT INTO vars (key, value) VALUES ($1, $2) 
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`
	_, err := db.ExecContext(ctx, query, key, value)
	return err
}

// InsertTransaction inserts/updates a transaction (handles block_hash as array)
func InsertTransaction(ctx context.Context, tx *Transaction) error {
	query := `INSERT INTO transactions (
		subnetwork_id, transaction_id, hash, mass, block_hash, block_time,
		is_accepted, accepting_block_hash, payload
	) VALUES (
		$1, $2, $3, $4, $5, $6, $7, $8, $9
	) ON CONFLICT (transaction_id) DO UPDATE SET
		block_hash = COALESCE(transactions.block_hash, EXCLUDED.block_hash),
		block_time = COALESCE(transactions.block_time, EXCLUDED.block_time),
		is_accepted = EXCLUDED.is_accepted,
		accepting_block_hash = EXCLUDED.accepting_block_hash`

	_, err := db.ExecContext(ctx, query,
		tx.SubnetworkID,
		tx.TransactionID,
		tx.Hash,
		tx.Mass,
		pq.Array(tx.BlockHash), // []string works with sqlx + pq driver
		tx.BlockTime,
		tx.IsAccepted,
		tx.AcceptingBlockHash,
		tx.Payload,
	)
	return err
}

// InsertTransactionsBatch inserts multiple transactions in a single multi-row query
func InsertTransactionsBatch(ctx context.Context, txs []*Transaction) error {
	if len(txs) == 0 {
		return nil
	}

	// 9 parameters per transaction
	valueStrings := make([]string, 0, len(txs))
	valueArgs := make([]interface{}, 0, len(txs)*9)

	for i, tx := range txs {
		offset := i * 9
		valueStrings = append(valueStrings, fmt.Sprintf(
			"($%d, $%d, $%d, $%d, $%d, $%d, $%d, $%d, $%d)",
			offset+1, offset+2, offset+3, offset+4, offset+5, offset+6, offset+7, offset+8, offset+9,
		))
		valueArgs = append(valueArgs,
			tx.SubnetworkID,
			tx.TransactionID,
			tx.Hash,
			tx.Mass,
			pq.Array(tx.BlockHash),
			tx.BlockTime,
			tx.IsAccepted,
			tx.AcceptingBlockHash,
			tx.Payload,
		)
	}

	query := fmt.Sprintf(`INSERT INTO transactions (
		subnetwork_id, transaction_id, hash, mass, block_hash, block_time,
		is_accepted, accepting_block_hash, payload
	) VALUES %s ON CONFLICT (transaction_id) DO UPDATE SET
		block_hash = COALESCE(transactions.block_hash, EXCLUDED.block_hash),
		block_time = COALESCE(transactions.block_time, EXCLUDED.block_time),
		is_accepted = EXCLUDED.is_accepted,
		accepting_block_hash = EXCLUDED.accepting_block_hash`, strings.Join(valueStrings, ","))

	_, err := db.ExecContext(ctx, query, valueArgs...)
	return err
}

// InsertTransactionOutput inserts a transaction output
func InsertTransactionOutput(ctx context.Context, output *TransactionOutput) error {
	query := `INSERT INTO transactions_outputs (
		transaction_id, index, amount, script_public_key,
		script_public_key_address, script_public_key_type, accepting_block_hash
	) VALUES (
		:transaction_id, :index, :amount, :script_public_key,
		:script_public_key_address, :script_public_key_type, :accepting_block_hash
	) ON CONFLICT DO NOTHING`

	_, err := db.NamedExecContext(ctx, query, output)
	return err
}

// func InsertTransactionOutputsBatch(ctx context.Context, outputs []*TransactionOutput) error {
// 	if len(outputs) == 0 {
// 		return nil
// 	}

// 	// 6 parameters per transaction output
// 	valueStrings := make([]string, 0, len(outputs))
// 	valueArgs := make([]interface{}, 0, len(outputs)*6)

// 	for i, out := range outputs {
// 		offset := i * 6
// 		valueStrings = append(valueStrings, fmt.Sprintf(
// 			"($%d, $%d, $%d, $%d, $%d, $%d)",
// 			offset+1, offset+2, offset+3, offset+4, offset+5, offset+6,
// 		))
// 		valueArgs = append(valueArgs,
// 			out.TransactionID,
// 			out.Index,
// 			out.Amount,
// 			out.ScriptPublicKey,
// 			out.Address,
// 			out.ScriptType,
// 		)
// 	}

// 	query := fmt.Sprintf(`INSERT INTO transactions_outputs (
// 		transaction_id, index, amount, script_public_key,
// 		script_public_key_address, script_public_key_type
// 	) VALUES %s ON CONFLICT (transaction_id, index) DO NOTHING`, strings.Join(valueStrings, ","))

// 	_, err := db.ExecContext(ctx, query, valueArgs...)
// 	return err
// }

func InsertTransactionOutputsBatch(ctx context.Context, outputs []*TransactionOutput) error {
	if len(outputs) == 0 {
		return nil
	}

	valueStrings := make([]string, 0, len(outputs))
	valueArgs := make([]interface{}, 0, len(outputs)*6)

	for i, out := range outputs {
		offset := i * 6
		valueStrings = append(valueStrings, fmt.Sprintf(
			"($%d, $%d, $%d, $%d, $%d, $%d)",
			offset+1, offset+2, offset+3, offset+4, offset+5, offset+6,
		))
		valueArgs = append(valueArgs,
			out.TransactionID,
			out.Index,
			out.Amount,
			out.ScriptPublicKey,
			out.Address,
			out.ScriptType,
		)
	}

	// Removed the ON CONFLICT clause
	query := fmt.Sprintf(`INSERT INTO transactions_outputs (
		transaction_id, index, amount, script_public_key,
		script_public_key_address, script_public_key_type
	) VALUES %s`, strings.Join(valueStrings, ","))

	_, err := db.ExecContext(ctx, query, valueArgs...)
	return err
}

// InsertTransactionInput inserts a transaction input
func InsertTransactionInput(ctx context.Context, input *TransactionInput) error {
	query := `INSERT INTO transactions_inputs (
		transaction_id, index, previous_outpoint_hash,
		previous_outpoint_index, signature_script, sig_op_count
	) VALUES (
		:transaction_id, :index, :previous_outpoint_hash,
		:previous_outpoint_index, :signature_script, :sig_op_count
	) ON CONFLICT DO NOTHING`

	_, err := db.NamedExecContext(ctx, query, input)
	return err
}

// InsertTransactionInputsBatch batch inserts inputs
func InsertTransactionInputsBatch(ctx context.Context, inputs []*TransactionInput) error {
	if len(inputs) == 0 {
		return nil
	}

	valueStrings := make([]string, 0, len(inputs))
	valueArgs := make([]interface{}, 0, len(inputs)*5)

	for i, in := range inputs {
		offset := i * 5
		valueStrings = append(valueStrings, fmt.Sprintf(
			"($%d, $%d, $%d, $%d, $%d)",
			offset+1, offset+2, offset+3, offset+4, offset+5,
		))
		valueArgs = append(valueArgs,
			in.TransactionID,
			in.Index,
			in.PreviousOutpointHash,
			in.PreviousOutpointIndex,
			in.SignatureScript,
		)
	}

	query := fmt.Sprintf(`INSERT INTO transactions_inputs (
		transaction_id, index, previous_outpoint_hash, previous_outpoint_index, signature_script
	) VALUES %s`, strings.Join(valueStrings, ","))

	_, err := db.ExecContext(ctx, query, valueArgs...)
	return err
}

// GetBalance retrieves address balance
func GetBalance(ctx context.Context, address string) (*Balance, error) {
	query := `SELECT script_public_key_address, balance FROM balances WHERE script_public_key_address = $1`
	balance := &Balance{}
	err := db.GetContext(ctx, balance, query, address)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return balance, nil
}

// InsertOrUpdateBalance updates balance
func InsertOrUpdateBalance(ctx context.Context, balance *Balance) error {
	query := `INSERT INTO balances (script_public_key_address, balance) 
		VALUES (:address, :balance)
		ON CONFLICT (script_public_key_address) 
		DO UPDATE SET balance = EXCLUDED.balance, updated_at = NOW()`

	_, err := db.NamedExecContext(ctx, query, balance)
	return err
}

// Other helper functions remain unchanged (they were already compatible)
func GetTransactionOutputsByPrevious(ctx context.Context, txID string, index int) (*TransactionOutput, error) {
	query := `SELECT * FROM transactions_outputs WHERE transaction_id = $1 AND index = $2`
	output := &TransactionOutput{}
	err := db.GetContext(ctx, output, query, txID, index)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return output, nil
}

func CheckTransactionsExist(ctx context.Context, txIDs []string) (map[string]bool, error) {
	if len(txIDs) == 0 {
		return nil, nil
	}

	query := `SELECT t.transaction_id 
	          FROM transactions t 
	          JOIN unnest($1::text[]) WITH ORDINALITY AS u(id) ON t.transaction_id = u.id`

	rows, err := db.QueryContext(ctx, query, pq.Array(txIDs))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	existing := make(map[string]bool)
	for rows.Next() {
		var id string
		_ = rows.Scan(&id)
		existing[id] = true
	}
	return existing, nil
}

func GetTransactionOutputsByTransaction(ctx context.Context, txID string) ([]*TransactionOutput, error) {
	query := `SELECT * FROM transactions_outputs WHERE transaction_id = $1`
	outputs := []*TransactionOutput{}
	err := db.SelectContext(ctx, &outputs, query, txID)
	return outputs, err
}

func GetTransactionInputsByTransaction(ctx context.Context, txID string) ([]*TransactionInput, error) {
	query := `SELECT * FROM transactions_inputs WHERE transaction_id = $1`
	inputs := []*TransactionInput{}
	err := db.SelectContext(ctx, &inputs, query, txID)
	return inputs, err
}

func UpdateTransactionAccepted(ctx context.Context, txIDs []string, accepted bool, acceptingBlockHash string) (int64, error) {
	if len(txIDs) == 0 {
		return 0, nil
	}

	query := `
		UPDATE transactions 
		SET is_accepted = $1, 
		    accepting_block_hash = $2 
		WHERE transaction_id = ANY($3::text[])`

	result, err := db.ExecContext(ctx, query, accepted, acceptingBlockHash, pq.Array(txIDs))
	if err != nil {
		logger.Error("Failed to update transaction acceptance",
			zap.Int("tx_count", len(txIDs)),
			zap.Bool("accepted", accepted),
			zap.Error(err))
		return 0, err
	}

	affected, _ := result.RowsAffected()
	return affected, nil
}

// UpdateTransactionAcceptedByBlock updates transactions based on accepting block hash
func UpdateTransactionAcceptedByBlock(ctx context.Context, blockHashes []string, accepted bool) (int64, error) {
	if len(blockHashes) == 0 {
		return 0, nil
	}

	var query string
	if accepted {
		query = `UPDATE transactions 
		         SET is_accepted = $1 
		         WHERE accepting_block_hash = ANY($2::text[])`
	} else {
		query = `UPDATE transactions 
		         SET is_accepted = $1, 
		             accepting_block_hash = NULL 
		         WHERE accepting_block_hash = ANY($2::text[])`
	}

	result, err := db.ExecContext(ctx, query, accepted, pq.Array(blockHashes))
	if err != nil {
		return 0, err
	}

	affected, _ := result.RowsAffected()
	return affected, nil
}

// GetAddressesFromOutputs retrieves addresses from transaction outputs
func GetAddressesFromOutputs(ctx context.Context, txIDs []string) ([]string, error) {
	if len(txIDs) == 0 {
		return nil, nil
	}

	query := `
		SELECT DISTINCT script_public_key_address 
		FROM transactions_outputs 
		WHERE transaction_id = ANY($1::text[]) 
		  AND script_public_key_address IS NOT NULL`

	rows, err := db.QueryContext(ctx, query, pq.Array(txIDs))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	addresses := make([]string, 0, 64) // pre-allocate reasonably
	for rows.Next() {
		var addr string
		if err := rows.Scan(&addr); err != nil {
			return nil, err
		}
		if addr != "" {
			addresses = append(addresses, addr)
		}
	}

	return addresses, rows.Err()
}

// InsertTxAddrMapping inserts transaction-address mappings
func InsertTxAddrMapping(ctx context.Context, mappings []*TxAddrMapping) error {
	if len(mappings) == 0 {
		return nil
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	for _, mapping := range mappings {
		query := `INSERT INTO tx_id_address_mapping (transaction_id, address, block_time)
			VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`
		_, err := tx.ExecContext(ctx, query, mapping.TransactionID, mapping.Address, mapping.BlockTime)
		if err != nil {
			logger.Error("Failed to insert tx addr mapping",
				zap.String("tx_id", mapping.TransactionID),
				zap.String("address", mapping.Address),
				zap.Error(err))
			return err
		}
	}

	return tx.Commit()
}

type TransactionAddressMapping struct {
	TransactionID string `db:"transaction_id"`
	Address       string `db:"address"`
	BlockTime     int64  `db:"block_time"`
}

func InsertAddressMappingsBatch(ctx context.Context, mappings []*TransactionAddressMapping) error {
	if len(mappings) == 0 {
		return nil
	}

	// Use standard batch format used elsewhere in your database.go
	query := `INSERT INTO tx_id_address_mapping (transaction_id, address, block_time) 
	          VALUES (:transaction_id, :address, :block_time)
	          ON CONFLICT DO NOTHING`

	_, err := db.NamedExecContext(ctx, query, mappings)
	return err
}

// GetAllAddresses retrieves all unique addresses from the database
func GetAllAddresses(ctx context.Context) ([]string, error) {
	// First try to get from balances table (faster if populated)
	query := `SELECT DISTINCT script_public_key_address FROM balances WHERE script_public_key_address IS NOT NULL`
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	addresses := make([]string, 0)
	for rows.Next() {
		var addr string
		if err := rows.Scan(&addr); err != nil {
			return nil, err
		}
		if addr != "" {
			addresses = append(addresses, addr)
		}
	}

	// If no addresses in balances, try outputs
	if len(addresses) == 0 {
		query = `SELECT DISTINCT script_public_key_address FROM transactions_outputs WHERE script_public_key_address IS NOT NULL`
		rows, err := db.QueryContext(ctx, query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		for rows.Next() {
			var addr string
			if err := rows.Scan(&addr); err != nil {
				return nil, err
			}
			if addr != "" {
				addresses = append(addresses, addr)
			}
		}
	}

	return addresses, nil
}

// GetAddressBatch retrieves a batch of addresses for balance updates
func GetAddressBatch(ctx context.Context, batchSize, offset int) ([]string, error) {
	// Try balances first
	query := `SELECT script_public_key_address FROM balances WHERE script_public_key_address IS NOT NULL ORDER BY script_public_key_address LIMIT $1 OFFSET $2`
	rows, err := db.QueryContext(ctx, query, batchSize, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	addresses := make([]string, 0, batchSize)
	for rows.Next() {
		var addr string
		if err := rows.Scan(&addr); err != nil {
			return nil, err
		}
		if addr != "" {
			addresses = append(addresses, addr)
		}
	}

	// If we didn't get enough, try outputs
	if len(addresses) < batchSize {
		remaining := batchSize - len(addresses)
		query = `SELECT DISTINCT script_public_key_address FROM transactions_outputs WHERE script_public_key_address IS NOT NULL AND script_public_key_address NOT IN (SELECT script_public_key_address FROM balances WHERE script_public_key_address IS NOT NULL) ORDER BY script_public_key_address LIMIT $1 OFFSET $2`
		rows, err := db.QueryContext(ctx, query, remaining, offset)
		if err != nil {
			return addresses, nil // Return what we have
		}
		defer rows.Close()

		for rows.Next() {
			var addr string
			if err := rows.Scan(&addr); err != nil {
				return addresses, nil
			}
			if addr != "" {
				addresses = append(addresses, addr)
			}
		}
	}

	return addresses, nil
}
