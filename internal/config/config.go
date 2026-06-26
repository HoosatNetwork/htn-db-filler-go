// Package config provides configuration management using environment variables
package config

import (
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/viper"
	"go.uber.org/zap"
)

// Config holds all application configuration
type Config struct {
	// Database configuration
	SQLURI string

	// HTND RPC configuration
	HTNDHosts   []string
	UseGRPC     bool

	// Processing configuration
	StartHash          string
	FindStartBlock     bool
	BatchProcessing    bool
	BlockCommitBatch   int
	ClusterSize        int
	CatchUpClusterSize int
	ClusterWaitSeconds time.Duration

	// Balance configuration
	BalanceEnabled          bool
	UpdateBalanceOnBoot     bool
	UpdateBalanceOnly       bool
	BalanceOnlyRefreshSecs  int
	BalancePauseSeconds     float64
	BalanceBatchSize        int
	BalanceCommitEvery      int
	BalanceDeadlockRetries  int
	BalanceDeadlockBackoff  float64
	BalanceRPCTimeout       float64
	BalanceRetryBaseDelay   float64
	BalanceRetryMaxDelay    float64
	BalanceRetryMaxAttempts int
	BalanceThreaded         bool

	// Transaction mapping configuration
	TxBatchSize              int
	TxAddrMappingLimit       int
	TxAddrMappingRetries     int
	TxAddrMappingLockTimeout int
	TxAddrMappingStmtTimeout int

	// Virtual chain configuration
	BTreeSize int

	// Other configuration
	Debug              bool
	Profile            bool
	StartTxAddrUpdater bool

	// Time drift guard
	MaxTimeDriftSeconds int64
}

// Global config instance
var globalConfig *Config
var logger *zap.Logger

// Init initializes the configuration from environment variables
func Init() *Config {
	logger, _ = zap.NewProduction()
	defer logger.Sync()

	v := viper.New()
	v.AutomaticEnv()
	v.SetEnvKeyReplacer(strings.NewReplacer("-", "_", ".", "_"))

	// Database configuration
	v.SetDefault("SQL_URI", "postgresql://user:password@127.0.0.1:5432/database?sslmode=disable")

	// HTND hosts - read up to 100 hosts
	htndHosts := make([]string, 0)
	for i := 1; i <= 100; i++ {
		host := os.Getenv("HTND_HOSTS_" + strconv.Itoa(i))
		if host != "" {
			htndHosts = append(htndHosts, strings.TrimSpace(host))
		} else {
			break
		}
	}

	// RPC configuration
	v.SetDefault("USE_GRPC", true)

	// Processing configuration
	v.SetDefault("START_HASH", "")
	v.SetDefault("FIND_START_BLOCK", false)
	v.SetDefault("BATCH_PROCESSING", false)
	v.SetDefault("BLOCK_COMMIT_BATCH", 100)
	v.SetDefault("CLUSTER_SIZE", 5)
	v.SetDefault("CATCH_UP_CLUSTER_SIZE", 500)
	v.SetDefault("CLUSTER_WAIT_SECONDS", 1)

	// Balance configuration
	v.SetDefault("BALANCE_ENABLED", false)
	v.SetDefault("UPDATE_BALANCE_ON_BOOT", false)
	v.SetDefault("UPDATE_BALANCE_ONLY", false)
	v.SetDefault("BALANCE_ONLY_REFRESH_SECONDS", 1800)
	v.SetDefault("BALANCE_PAUSE_SECONDS", 0.05)
	v.SetDefault("BALANCE_BATCH_SIZE", 25)
	v.SetDefault("BALANCE_COMMIT_EVERY", 1)
	v.SetDefault("BALANCE_DEADLOCK_RETRIES", 5)
	v.SetDefault("BALANCE_DEADLOCK_BACKOFF_SECONDS", 0.2)
	v.SetDefault("BALANCE_RPC_TIMEOUT_SECONDS", 180)
	v.SetDefault("BALANCE_RETRY_BASE_DELAY_SECONDS", 1)
	v.SetDefault("BALANCE_RETRY_MAX_DELAY_SECONDS", 60)
	v.SetDefault("BALANCE_RETRY_MAX_ATTEMPTS", 5)
	v.SetDefault("BALANCE_THREADED", true)

	// Transaction mapping configuration
	v.SetDefault("TX_BATCH_SIZE", 100)
	v.SetDefault("TX_ADDR_MAPPING_LIMIT", 500)
	v.SetDefault("TX_ADDR_MAPPING_RETRIES", 3)
	v.SetDefault("TX_ADDR_MAPPING_LOCK_TIMEOUT_MS", 200)
	v.SetDefault("TX_ADDR_MAPPING_STATEMENT_TIMEOUT_MS", 5000)

	// Virtual chain configuration
	v.SetDefault("B_TREE_SIZE", 2500)

	// Other configuration
	v.SetDefault("DEBUG", false)
	v.SetDefault("PROFILE", false)
	v.SetDefault("START_TX_ADDR_MAPPING_UPDATER", false)

	// Time drift guard
	v.SetDefault("MAX_TIME_DRIFT_SECONDS", 1800)

	config := &Config{
		SQLURI:                   v.GetString("SQL_URI"),
		HTNDHosts:                htndHosts,
		UseGRPC:                  v.GetBool("USE_GRPC"),
		StartHash:                v.GetString("START_HASH"),
		FindStartBlock:           v.GetBool("FIND_START_BLOCK"),
		BatchProcessing:          v.GetBool("BATCH_PROCESSING"),
		BlockCommitBatch:         v.GetInt("BLOCK_COMMIT_BATCH"),
		ClusterSize:              v.GetInt("CLUSTER_SIZE"),
		CatchUpClusterSize:       v.GetInt("CATCH_UP_CLUSTER_SIZE"),
		ClusterWaitSeconds:       time.Duration(v.GetInt("CLUSTER_WAIT_SECONDS")) * time.Second,
		BalanceEnabled:           v.GetBool("BALANCE_ENABLED"),
		UpdateBalanceOnBoot:      v.GetBool("UPDATE_BALANCE_ON_BOOT"),
		UpdateBalanceOnly:        v.GetBool("UPDATE_BALANCE_ONLY"),
		BalanceOnlyRefreshSecs:   v.GetInt("BALANCE_ONLY_REFRESH_SECONDS"),
		BalancePauseSeconds:      v.GetFloat64("BALANCE_PAUSE_SECONDS"),
		BalanceBatchSize:         v.GetInt("BALANCE_BATCH_SIZE"),
		BalanceCommitEvery:       v.GetInt("BALANCE_COMMIT_EVERY"),
		BalanceDeadlockRetries:   v.GetInt("BALANCE_DEADLOCK_RETRIES"),
		BalanceDeadlockBackoff:   v.GetFloat64("BALANCE_DEADLOCK_BACKOFF_SECONDS"),
		BalanceRPCTimeout:        v.GetFloat64("BALANCE_RPC_TIMEOUT_SECONDS"),
		BalanceRetryBaseDelay:    v.GetFloat64("BALANCE_RETRY_BASE_DELAY_SECONDS"),
		BalanceRetryMaxDelay:     v.GetFloat64("BALANCE_RETRY_MAX_DELAY_SECONDS"),
		BalanceRetryMaxAttempts:  v.GetInt("BALANCE_RETRY_MAX_ATTEMPTS"),
		BalanceThreaded:          v.GetBool("BALANCE_THREADED"),
		TxBatchSize:              v.GetInt("TX_BATCH_SIZE"),
		TxAddrMappingLimit:       v.GetInt("TX_ADDR_MAPPING_LIMIT"),
		TxAddrMappingRetries:     v.GetInt("TX_ADDR_MAPPING_RETRIES"),
		TxAddrMappingLockTimeout: v.GetInt("TX_ADDR_MAPPING_LOCK_TIMEOUT_MS"),
		TxAddrMappingStmtTimeout: v.GetInt("TX_ADDR_MAPPING_STATEMENT_TIMEOUT_MS"),
		BTreeSize:                v.GetInt("B_TREE_SIZE"),
		Debug:                    v.GetBool("DEBUG"),
		Profile:                  v.GetBool("PROFILE"),
		StartTxAddrUpdater:       v.GetBool("START_TX_ADDR_MAPPING_UPDATER"),
		MaxTimeDriftSeconds:      v.GetInt64("MAX_TIME_DRIFT_SECONDS"),
	}

	globalConfig = config

	logger.Info("Configuration loaded",
		zap.Int("htnd_hosts_count", len(config.HTNDHosts)),
		zap.Bool("use_grpc", config.UseGRPC),
		zap.Bool("batch_processing", config.BatchProcessing),
		zap.Bool("balance_enabled", config.BalanceEnabled),
		zap.Int("block_commit_batch", config.BlockCommitBatch),
	)

	return config
}

// Get returns the global configuration
func Get() *Config {
	if globalConfig == nil {
		return Init()
	}
	return globalConfig
}

// Validate validates the configuration
func (c *Config) Validate() error {
	if len(c.HTNDHosts) == 0 {
		return os.ErrInvalid
	}
	return nil
}
