// Package models contains database models
package models

import (
	"database/sql"
	"time"
)

// Block represents a block in the HTN blockchain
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
	CreatedAt            time.Time `db:"created_at"`
	UpdatedAt            time.Time `db:"updated_at"`
}

// Transaction represents a transaction in the HTN blockchain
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
	CreatedAt          time.Time      `db:"created_at"`
	UpdatedAt          time.Time      `db:"updated_at"`
}

// TransactionOutput represents an output in a transaction
type TransactionOutput struct {
	ID                     int64     `db:"id"`
	TransactionID          string    `db:"transaction_id"`
	Index                  int       `db:"index"`
	Amount                 int64     `db:"amount"`
	ScriptPublicKey        string    `db:"script_public_key"`
	ScriptPublicKeyAddress string    `db:"script_public_key_address"`
	ScriptPublicKeyType    string    `db:"script_public_key_type"`
	AcceptingBlockHash     string    `db:"accepting_block_hash"`
	CreatedAt              time.Time `db:"created_at"`
}

// TransactionInput represents an input in a transaction
type TransactionInput struct {
	ID                    int64     `db:"id"`
	TransactionID         string    `db:"transaction_id"`
	Index                 int       `db:"index"`
	PreviousOutpointHash  string    `db:"previous_outpoint_hash"`
	PreviousOutpointIndex int       `db:"previous_outpoint_index"`
	SignatureScript       string    `db:"signature_script"`
	SigOpCount            int       `db:"sig_op_count"`
	CreatedAt             time.Time `db:"created_at"`
}

// Balance represents an address balance
type Balance struct {
	ScriptPublicKeyAddress string    `db:"script_public_key_address"`
	Balance                int64     `db:"balance"`
	CreatedAt              time.Time `db:"created_at"`
	UpdatedAt              time.Time `db:"updated_at"`
}

// TxAddrMapping represents the mapping between transactions and addresses
type TxAddrMapping struct {
	ID            int64     `db:"id"`
	TransactionID string    `db:"transaction_id"`
	Address       string    `db:"address"`
	BlockTime     int64     `db:"block_time"`
	CreatedAt     time.Time `db:"created_at"`
}

// Variable represents a key-value pair for application state
type Variable struct {
	Key   string `db:"key"`
	Value string `db:"value"`
}
