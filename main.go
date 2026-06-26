package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/HoosatNetwork/htn-db-filler-go/internal/config"
	"github.com/HoosatNetwork/htn-db-filler-go/internal/db"
	"github.com/HoosatNetwork/htn-db-filler-go/internal/helper"
	"github.com/HoosatNetwork/htn-db-filler-go/internal/processor"
	"github.com/HoosatNetwork/htn-db-filler-go/internal/rpc"
	"go.uber.org/zap"
)

var (
	logger *zap.Logger
)

func init() {
	var err error
	logger, err = zap.NewProduction()
	if err != nil {
		fmt.Printf("Failed to create logger: %v\n", err)
		os.Exit(1)
	}
}

func main() {
	defer logger.Sync()

	logger.Info("Starting HTN Database Filler (Go version)")

	// Initialize configuration
	cfg := config.Init()
	if err := cfg.Validate(); err != nil {
		logger.Fatal("Invalid configuration", zap.Error(err))
	}

	logger.Info("Initialize database")
	// Initialize database
	ctx := context.Background()
	if _, err := db.Init(); err != nil {
		logger.Fatal("Failed to initialize database", zap.Error(err))
	}

	logger.Info("Ensure tables")
	// Ensure tables exist
	if err := db.EnsureTables(ctx); err != nil {
		logger.Fatal("Failed to ensure database tables", zap.Error(err))
	}

	logger.Info("Start HTND multi-client")
	// Initialize HTND multi-client
	client := rpc.NewHTNDMultiClient(cfg.HTNDHosts, cfg.UseGRPC)
	if err := client.InitializeAll(ctx); err != nil {
		logger.Fatal("Failed to initialize HTND clients", zap.Error(err))
	}

	// Wait for sync
	logger.Info("Waiting for HTND node to sync...")
	if err := client.WaitForSync(ctx, 60*time.Second); err != nil {
		logger.Fatal("Failed to wait for sync", zap.Error(err))
	}
	logger.Info("HTND node is synced")

	// Find start hash
	startHash := cfg.StartHash
	if startHash == "" {
		// Try to get from key-value store
		var err error
		startHash, err = helper.Get("vspc_last_start_hash")
		if err != nil {
			logger.Warn("Failed to get start hash from key-value store", zap.Error(err))
		}
	}

	// If still no start hash, get from DAG info
	if startHash == "" {
		info, err := client.GetBlockDagInfo(ctx)
		if err != nil {
			logger.Fatal("Failed to get block DAG info", zap.Error(err))
		}
		if len(info.VirtualParentHashes) > 0 {
			startHash = info.VirtualParentHashes[0]
			logger.Info("Using virtual parent hash as start point", zap.String("hash", startHash))
		}
	}

	// Override with environment variable if set
	if envStartHash := os.Getenv("START_HASH"); envStartHash != "" {
		startHash = envStartHash
		logger.Info("Using START_HASH from environment", zap.String("hash", startHash))
	}

	// If FIND_START_BLOCK is enabled, try to find the highest block in DB
	if cfg.FindStartBlock {
		logger.Info("Finding start block from database...")
		highestBlock, err := db.GetHighestBlock(ctx)
		if err != nil {
			logger.Warn("Failed to get highest block from database", zap.Error(err))
		} else if highestBlock != nil {
			startHash = highestBlock.Hash
			logger.Info("Found highest block in DB",
				zap.String("hash", startHash),
				zap.Int64("blue_score", highestBlock.BlueScore))
		} else {
			logger.Info("No blocks found in database, using virtual parent hash")
		}
	}

	logger.Info("Starting with hash", zap.String("start_hash", startHash))

	// Initialize processors
	balanceProcessor := processor.NewBalanceProcessor(client, cfg)

	// Handle UPDATE_BALANCE_ONLY mode
	if cfg.UpdateBalanceOnly {
		logger.Info("Running in UPDATE_BALANCE_ONLY mode")
		if cfg.UpdateBalanceOnBoot {
			if err := balanceProcessor.UpdateAllBalances(ctx); err != nil {
				logger.Error("Failed to update balances on boot", zap.Error(err))
			}
		}

		refreshInterval := time.Duration(cfg.BalanceOnlyRefreshSecs) * time.Second
		for {
			start := time.Now()
			if err := balanceProcessor.UpdateAllBalances(ctx); err != nil {
				logger.Error("Failed to update balances", zap.Error(err))
			}
			duration := time.Since(start)
			logger.Info("Balance refresh completed",
				zap.Duration("duration", duration),
				zap.Duration("next_refresh", refreshInterval))
			select {
			case <-time.After(refreshInterval):
			case <-ctx.Done():
				return
			}
		}
	}

	// Create virtual chain processor
	vcp := processor.NewVirtualChainProcessor(client, startHash)

	// Create blocks processor
	bp := processor.NewBlocksProcessor(client, vcp, balanceProcessor, cfg)

	var wg sync.WaitGroup
	vcpCtx, vcpCancel := context.WithCancel(ctx) // or reuse the main ctx
	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("Starting VirtualChainProcessor")
		vcp.ProcessVCP(vcpCtx, 5*time.Second) // adjust interval as needed
	}()

	// Start blocks processor in a goroutine
	ctx, cancel := context.WithCancel(ctx)

	// Handle graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Start blocks processor
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				logger.Info("Blocks processor stopped")
				return
			default:
				if err := bp.Loop(ctx, startHash); err != nil {
					logger.Error("Blocks processor error", zap.Error(err))
					// Exponential backoff
					time.Sleep(5 * time.Second)
				}
			}
		}
	}()

	// Wait for shutdown signal
	<-sigChan
	logger.Info("Shutdown signal received")

	// Cancel context to stop processors
	cancel()
	vcpCancel()

	// Wait for all goroutines to finish
	wg.Wait()

	// Close database connection
	if err := db.Close(); err != nil {
		logger.Error("Failed to close database", zap.Error(err))
	}

	logger.Info("HTN Database Filler stopped")
}
