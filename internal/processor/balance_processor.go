// Package processor provides balance processing functionality
package processor

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/HoosatNetwork/htn-db-filler-go/internal/config"
	"github.com/HoosatNetwork/htn-db-filler-go/internal/db"
	"github.com/HoosatNetwork/htn-db-filler-go/internal/rpc"
	"go.uber.org/zap"
)

var (
	balanceLogger *zap.Logger
)

func init() {
	var err error
	balanceLogger, err = zap.NewProduction()
	if err != nil {
		panic(err)
	}
}

// BalanceProcessor handles balance updates
type BalanceProcessor struct {
	client             *rpc.HTNDMultiClient
	cfg                *config.Config
	pendingAddresses   []string
	pendingMutex       sync.Mutex
	retryCounts        map[string]int
	retryMutex         sync.Mutex
	stop               chan struct{}
	workerWg           sync.WaitGroup
	lastEnqueueLogTime time.Time
}

// NewBalanceProcessor creates a new BalanceProcessor
func NewBalanceProcessor(client *rpc.HTNDMultiClient, cfg *config.Config) *BalanceProcessor {
	return &BalanceProcessor{
		client:           client,
		cfg:              cfg,
		pendingAddresses: make([]string, 0),
		retryCounts:      make(map[string]int),
		stop:             make(chan struct{}),
	}
}

// StartWorker starts the balance update worker
func (bp *BalanceProcessor) StartWorker() {
	if !bp.cfg.BalanceThreaded {
		return
	}

	bp.workerWg.Add(1)
	go func() {
		defer bp.workerWg.Done()
		bp.workerLoop()
	}()

	balanceLogger.Info("Balance processor worker started")
}

// StopWorker stops the balance update worker
func (bp *BalanceProcessor) StopWorker() {
	close(bp.stop)
	bp.workerWg.Wait()
	balanceLogger.Info("Balance processor worker stopped")
}

// workerLoop is the main worker loop for balance updates
func (bp *BalanceProcessor) workerLoop() {
	ctx := context.Background()

	for {
		select {
		case <-bp.stop:
			return
		default:
			// Wait for work
			if len(bp.pendingAddresses) == 0 {
				time.Sleep(1 * time.Second)
				continue
			}

			// Process batch
			bp.processBatch(ctx)
		}
	}
}

// processBatch processes a batch of addresses
func (bp *BalanceProcessor) processBatch(ctx context.Context) {
	bp.pendingMutex.Lock()
	if len(bp.pendingAddresses) == 0 {
		bp.pendingMutex.Unlock()
		return
	}

	// Get batch
	batchSize := bp.cfg.BalanceBatchSize
	if batchSize <= 0 {
		batchSize = 25
	}

	batch := make([]string, 0, batchSize)
	if len(bp.pendingAddresses) <= batchSize {
		batch = bp.pendingAddresses
		bp.pendingAddresses = make([]string, 0)
	} else {
		batch = bp.pendingAddresses[:batchSize]
		bp.pendingAddresses = bp.pendingAddresses[batchSize:]
	}
	bp.pendingMutex.Unlock()

	if len(batch) == 0 {
		return
	}

	balanceLogger.Info("Processing balance batch", zap.Int("size", len(batch)))

	// Process addresses in the batch
	failedAddresses := make([]string, 0)
	successfulAddresses := make([]string, 0)

	for _, address := range batch {
		select {
		case <-bp.stop:
			return
		default:
			// Get balance from RPC
			balanceResp, err := bp.getBalanceFromRPC(ctx, address)
			if err != nil {
				balanceLogger.Error("Failed to get balance for address",
					zap.String("address", address),
					zap.Error(err))
				failedAddresses = append(failedAddresses, address)
				continue
			}

			// Update database
			if err := bp.updateBalanceInDB(ctx, address, balanceResp.Balance); err != nil {
				balanceLogger.Error("Failed to update balance in DB",
					zap.String("address", address),
					zap.Error(err))
				failedAddresses = append(failedAddresses, address)
				continue
			}

			successfulAddresses = append(successfulAddresses, address)

			// Rate limiting
			if bp.cfg.BalancePauseSeconds > 0 {
				time.Sleep(time.Duration(bp.cfg.BalancePauseSeconds*1000) * time.Millisecond)
			}
		}
	}

	// Schedule retries for failed addresses
	if len(failedAddresses) > 0 {
		bp.scheduleFailedRetries(failedAddresses)
	}

	// Clear retry state for successful addresses
	for _, addr := range successfulAddresses {
		bp.clearRetryState(addr)
	}

	balanceLogger.Info("Batch processing completed",
		zap.Int("successful", len(successfulAddresses)),
		zap.Int("failed", len(failedAddresses)))
}

// getBalanceFromRPC retrieves balance for an address from the RPC
func (bp *BalanceProcessor) getBalanceFromRPC(ctx context.Context, address string) (*rpc.BalanceResponse, error) {
	// Set timeout
	timeout := time.Duration(bp.cfg.BalanceRPCTimeout) * time.Second
	if timeout <= 0 {
		timeout = 180 * time.Second
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Retry with exponential backoff
	maxRetries := bp.cfg.BalanceRetryMaxAttempts
	if maxRetries <= 0 {
		maxRetries = 5
	}

	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			// Exponential backoff
			baseDelay := bp.cfg.BalanceRetryBaseDelay
			if baseDelay <= 0 {
				baseDelay = 1
			}
			maxDelay := bp.cfg.BalanceRetryMaxDelay
			if maxDelay <= 0 {
				maxDelay = 60
			}

			delay := math.Min(float64(baseDelay)*math.Pow(2, float64(attempt-1)), maxDelay)
			time.Sleep(time.Duration(delay) * time.Second)
		}

		resp, err := bp.client.GetBalance(ctx, address)
		if err != nil {
			lastErr = err
			balanceLogger.Warn("Balance RPC failed",
				zap.String("address", address),
				zap.Int("attempt", attempt+1),
				zap.Error(err))
			continue
		}

		// Check for error in response
		if resp.Error != nil {
			lastErr = fmt.Errorf("RPC error: %s", resp.Error.Message)
			balanceLogger.Warn("Balance RPC returned error",
				zap.String("address", address),
				zap.Int("attempt", attempt+1),
				zap.String("error_message", resp.Error.Message))
			continue
		}

		return resp, nil
	}

	return nil, lastErr
}

// updateBalanceInDB updates the balance for an address in the database
func (bp *BalanceProcessor) updateBalanceInDB(ctx context.Context, address string, balance int64) error {
	dbBalance := &db.Balance{
		Address: address,
		Balance: balance,
	}

	// Use retry logic for deadlocks
	maxDeadlockRetries := bp.cfg.BalanceDeadlockRetries
	if maxDeadlockRetries <= 0 {
		maxDeadlockRetries = 5
	}

	deadlockBackoff := bp.cfg.BalanceDeadlockBackoff
	if deadlockBackoff <= 0 {
		deadlockBackoff = 0.2
	}

	for attempt := 0; attempt <= maxDeadlockRetries; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(deadlockBackoff*1000) * time.Millisecond)
		}

		if err := db.InsertOrUpdateBalance(ctx, dbBalance); err != nil {
			// Check if it's a deadlock error
			if strings.Contains(err.Error(), "40P01") || strings.Contains(err.Error(), "40001") {
				balanceLogger.Warn("Deadlock detected",
					zap.String("address", address),
					zap.Int("attempt", attempt+1),
					zap.Error(err))
				continue
			}

			// For other errors, retry once more
			if attempt < maxDeadlockRetries-1 {
				continue
			}

			return err
		}

		return nil
	}

	return nil
}

// EnqueueBalanceUpdates enqueues addresses for balance updates
func (bp *BalanceProcessor) EnqueueBalanceUpdates(addresses []string) {
	if len(addresses) == 0 {
		return
	}

	bp.pendingMutex.Lock()
	defer bp.pendingMutex.Unlock()

	added := 0
	duplicates := 0
	invalid := 0

	for _, addr := range addresses {
		if addr == "" {
			invalid++
			continue
		}

		// Remove from retry state
		bp.retryMutex.Lock()
		delete(bp.retryCounts, addr)
		bp.retryMutex.Unlock()

		// Check if already in queue
		alreadyInQueue := false
		for _, existing := range bp.pendingAddresses {
			if existing == addr {
				alreadyInQueue = true
				break
			}
		}

		if alreadyInQueue {
			duplicates++
			continue
		}

		bp.pendingAddresses = append(bp.pendingAddresses, addr)
		added++
	}

	// Log enqueue statistics
	now := time.Now()
	if now.Sub(bp.lastEnqueueLogTime) >= 5*time.Second {
		balanceLogger.Info("Balance enqueue statistics",
			zap.Int("added", added),
			zap.Int("duplicates", duplicates),
			zap.Int("invalid", invalid),
			zap.Int("pending", len(bp.pendingAddresses)))
		bp.lastEnqueueLogTime = now
	}
}

// scheduleFailedRetries schedules retries for failed addresses
func (bp *BalanceProcessor) scheduleFailedRetries(addresses []string) {
	for _, address := range addresses {
		if address == "" {
			continue
		}

		bp.retryMutex.Lock()
		bp.retryCounts[address]++
		attempts := bp.retryCounts[address]
		bp.retryMutex.Unlock()

		// Check if we should drop this address
		maxAttempts := bp.cfg.BalanceRetryMaxAttempts
		if maxAttempts <= 0 {
			maxAttempts = 5
		}

		if attempts > maxAttempts {
			bp.retryMutex.Lock()
			delete(bp.retryCounts, address)
			bp.retryMutex.Unlock()
			balanceLogger.Error("Dropping address after max retries",
				zap.String("address", address),
				zap.Int("attempts", attempts))
			continue
		}

		// Calculate delay with exponential backoff
		baseDelay := bp.cfg.BalanceRetryBaseDelay
		if baseDelay <= 0 {
			baseDelay = 1
		}
		maxDelay := bp.cfg.BalanceRetryMaxDelay
		if maxDelay <= 0 {
			maxDelay = 60
		}

		delay := math.Min(float64(baseDelay)*math.Pow(2, float64(attempts-1)), maxDelay)

		balanceLogger.Warn("Scheduling retry for address",
			zap.String("address", address),
			zap.Int("attempts", attempts),
			zap.Float64("delay_seconds", delay))

		// Enqueue for retry after delay
		go func(addr string, delaySecs float64) {
			time.Sleep(time.Duration(delaySecs) * time.Second)
			if _, exists := bp.retryCounts[addr]; exists {
				bp.EnqueueBalanceUpdates([]string{addr})
			}
		}(address, delay)
	}
}

// clearRetryState clears the retry state for an address
func (bp *BalanceProcessor) clearRetryState(address string) {
	bp.retryMutex.Lock()
	defer bp.retryMutex.Unlock()
	delete(bp.retryCounts, address)
}

// UpdateAllBalances updates balances for all known addresses
func (bp *BalanceProcessor) UpdateAllBalances(ctx context.Context) error {
	batchSize := bp.cfg.BalanceBatchSize
	if batchSize <= 0 {
		batchSize = 25
	}

	// Get all addresses from database
	addresses, err := db.GetAllAddresses(ctx)
	if err != nil {
		balanceLogger.Error("Failed to get addresses from database", zap.Error(err))
		return err
	}

	balanceLogger.Info("Starting full balance refresh",
		zap.Int("total_addresses", len(addresses)),
		zap.Int("batch_size", batchSize))

	// Process addresses in batches
	for i := 0; i < len(addresses); i += batchSize {
		end := i + batchSize
		if end > len(addresses) {
			end = len(addresses)
		}
		batch := addresses[i:end]

		bp.EnqueueBalanceUpdates(batch)

		// If using threaded mode, wait a bit to allow processing
		if bp.cfg.BalanceThreaded {
			time.Sleep(1 * time.Second)
		} else {
			// Process directly
			bp.processBatch(ctx)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			// Continue to next batch
		}
	}

	balanceLogger.Info("Full balance refresh completed")
	return nil
}

// UpdateBalanceFromRPC updates balances for specific addresses
func (bp *BalanceProcessor) UpdateBalanceFromRPC(ctx context.Context, addresses []string, batchSize int) error {
	if len(addresses) == 0 {
		return nil
	}

	if batchSize <= 0 {
		batchSize = 10
	}

	balanceLogger.Info("Updating balances from RPC",
		zap.Int("address_count", len(addresses)),
		zap.Int("batch_size", batchSize))

	failedAddresses := make([]string, 0)

	// Process in batches
	for i := 0; i < len(addresses); i += batchSize {
		end := i + batchSize
		if end > len(addresses) {
			end = len(addresses)
		}
		batch := addresses[i:end]

		for _, address := range batch {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
				balanceResp, err := bp.getBalanceFromRPC(ctx, address)
				if err != nil {
					balanceLogger.Error("Failed to get balance for address",
						zap.String("address", address),
						zap.Error(err))
					failedAddresses = append(failedAddresses, address)
					continue
				}

				if err := bp.updateBalanceInDB(ctx, address, balanceResp.Balance); err != nil {
					balanceLogger.Error("Failed to update balance in DB",
						zap.String("address", address),
						zap.Error(err))
					failedAddresses = append(failedAddresses, address)
					continue
				}

				bp.clearRetryState(address)
			}
		}

		// Commit every batch
		// (Note: In this implementation, each update is committed individually)
	}

	if len(failedAddresses) > 0 {
		balanceLogger.Warn("Some addresses failed", zap.Int("count", len(failedAddresses)))
		// Schedule retries for failed addresses
		bp.scheduleFailedRetries(failedAddresses)
	}

	return nil
}
