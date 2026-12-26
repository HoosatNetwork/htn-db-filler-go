// Package processor provides block processing functionality
package processor

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/HoosatNetwork/htn-db-filler-go/internal/config"
	"github.com/HoosatNetwork/htn-db-filler-go/internal/db"
	"github.com/HoosatNetwork/htn-db-filler-go/internal/rpc"
	"go.uber.org/zap"
)

var (
	blocksLogger *zap.Logger
)

func init() {
	var err error
	blocksLogger, err = zap.NewProduction()
	if err != nil {
		panic(err)
	}
}

// BlocksProcessor handles the main block processing loop
type BlocksProcessor struct {
	client          *rpc.HTNDMultiClient
	vcp             *VirtualChainProcessor
	balance         *BalanceProcessor
	cfg             *config.Config
	startHashSet    bool
	synced          bool
	lastBlockTime   int64
	maxTimeDriftSec int64

	// Queues for batching
	blocksToAdd     []*db.Block
	txsToAdd        []*db.Transaction
	txsOutputsToAdd []*db.TransactionOutput
	txsInputsToAdd  []*db.TransactionInput

	// For tracking addresses for balance updates
	addressesToUpdate []string
	addressesMutex    sync.Mutex

	// Mutex for queue operations
	queueMutex sync.Mutex

	// Worker pools
	balanceWorkers int
}

// NewBlocksProcessor creates a new BlocksProcessor
func NewBlocksProcessor(client *rpc.HTNDMultiClient, vcp *VirtualChainProcessor, balance *BalanceProcessor, cfg *config.Config) *BlocksProcessor {
	return &BlocksProcessor{
		client:            client,
		vcp:               vcp,
		balance:           balance,
		cfg:               cfg,
		startHashSet:      false,
		synced:            false,
		lastBlockTime:     0,
		maxTimeDriftSec:   cfg.MaxTimeDriftSeconds,
		blocksToAdd:       make([]*db.Block, 0),
		txsToAdd:          make([]*db.Transaction, 0),
		txsOutputsToAdd:   make([]*db.TransactionOutput, 0),
		txsInputsToAdd:    make([]*db.TransactionInput, 0),
		addressesToUpdate: make([]string, 0),
		balanceWorkers:    4,
	}
}

// Loop is the main processing loop
func (bp *BlocksProcessor) Loop(ctx context.Context, startHash string) error {
	blocksLogger.Info("Start processing blocks from", zap.String("hash", startHash))

	// Use channels for concurrent processing
	blockChan := make(chan *BlockInfo, 100)
	commitChan := make(chan struct{}, 1)

	// Start worker goroutines
	var wg sync.WaitGroup

	// Block commit worker
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range commitChan {
			// The transactions of a block must be stored before the block. The virtual chain processor
			// marks the transactions a chain block accepted as soon as that block is stored, and then moves
			// past it, so a transaction stored later would stay unaccepted for good. The blocks are taken
			// from the queue first, because a block is queued only after its transactions.
			blocks := bp.takeQueuedBlocks()
			if err := bp.commitTransactions(); err != nil {
				blocksLogger.Error("Failed to commit transactions, keeping them and their blocks queued", zap.Error(err))
				bp.requeueBlocks(blocks)
				continue
			}
			if err := bp.commitBlocks(ctx, blocks); err != nil {
				blocksLogger.Error("Failed to commit blocks", zap.Error(err))
			}
			// Update balances if enabled
			if bp.cfg.BalanceEnabled && bp.synced {
				bp.commitBalances()
			}
		}
	}()

	// Block processing worker - queues the transactions of a block, then the block. One worker, because the
	// blocks have to be stored in the order of the walk: a chain block accepts transactions of earlier blocks.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for blockInfo := range blockChan {
			if err := bp.AddTxToQueue(ctx, blockInfo.BlockHash, blockInfo.Block); err != nil {
				blocksLogger.Error("Failed to queue transactions",
					zap.String("block", blockInfo.BlockHash[:8]+"..."),
					zap.Error(err))
			}
			if err := bp.AddBlockToQueue(blockInfo.BlockHash, blockInfo.Block); err != nil {
				blocksLogger.Error("Failed to queue block",
					zap.String("block", blockInfo.BlockHash[:8]+"..."),
					zap.Error(err))
			}
		}
	}()

	// Start block iterator
	if err := bp.blockIter(ctx, startHash, blockChan, commitChan); err != nil {
		return err
	}

	// Close channels to signal workers to stop
	close(blockChan)
	close(commitChan)

	// Wait for workers to finish
	wg.Wait()

	return nil
}

// BlockInfo contains block information
type BlockInfo struct {
	BlockHash string
	Block     *rpc.Block
}

// blockIter iterates through blocks starting from startHash
func (bp *BlocksProcessor) blockIter(ctx context.Context, startHash string, blockChan chan<- *BlockInfo, commitChan chan<- struct{}) error {
	lowHash := startHash

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			// Get DAG info
			dagInfo, err := bp.client.GetBlockDagInfo(ctx)
			if err != nil {
				blocksLogger.Error("Failed to get DAG info", zap.Error(err))
				time.Sleep(2 * time.Second)
				continue
			}

			tipHash := ""
			if len(dagInfo.TipHashes) > 0 {
				tipHash = dagInfo.TipHashes[0]
			}

			blocksLogger.Info("Requesting blocks with low hash", zap.String("low_hash", lowHash))

			// Get blocks
			start := time.Now()
			resp, err := bp.client.GetBlocks(ctx, lowHash, true)
			if err != nil {
				blocksLogger.Error("Failed to get blocks", zap.Error(err))
				time.Sleep(2 * time.Second)
				continue
			}
			reqDuration := time.Since(start)
			blocksLogger.Debug("getBlocksRequest completed",
				zap.Duration("duration", reqDuration),
				zap.Int("block_count", len(resp.Blocks)))

			if len(resp.BlockHashes) == 0 {
				blocksLogger.Info("No blocks received, waiting...")
				time.Sleep(1 * time.Second)
				continue
			}

			blocksLogger.Info("Received blocks",
				zap.Int("count", len(resp.BlockHashes)),
				zap.String("tip", tipHash[:8]+"..."))

			// Process each block
			advanced := false
			for i, blockHash := range resp.BlockHashes {
				if i >= len(resp.Blocks) {
					break
				}

				blockData := resp.Blocks[i]
				blockTime := int64(blockData.Header.Timestamp) / 1000

				// Time drift guard
				if bp.lastBlockTime > 0 && blockTime < bp.lastBlockTime-bp.maxTimeDriftSec {
					blocksLogger.Warn("Block has old timestamp, skipping",
						zap.String("block", blockHash[:8]+"..."),
						zap.Int64("block_time", blockTime),
						zap.Int64("last_block_time", bp.lastBlockTime))
					continue
				}

				// Check if this is the tip
				if blockHash == tipHash {
					blocksLogger.Info("Found tip hash, generator is synced")
					bp.synced = true
					break
				}

				// Send block to the worker
				blockChan <- &BlockInfo{
					BlockHash: blockHash,
					Block:     blockData,
				}

				// Update last seen time
				if blockTime >= bp.lastBlockTime {
					bp.lastBlockTime = blockTime
				}

				advanced = true
			}

			// Determine cluster size
			clusterSize := bp.cfg.CatchUpClusterSize
			if bp.synced {
				clusterSize = bp.cfg.ClusterSize
			}

			// Check if we should commit
			if len(bp.blocksToAdd) >= clusterSize {
				commitChan <- struct{}{}
			}

			// Update low_hash
			if bp.synced {
				lowHash = tipHash
				blocksLogger.Info("Synced to tip, waiting",
					zap.Duration("wait_duration", bp.cfg.ClusterWaitSeconds))
				time.Sleep(bp.cfg.ClusterWaitSeconds)
			} else {
				if advanced && len(resp.BlockHashes) > 0 {
					lastHash := resp.BlockHashes[len(resp.BlockHashes)-1]
					lastTime := int64(resp.Blocks[len(resp.Blocks)-1].Header.Timestamp) / 1000
					if lastTime >= bp.lastBlockTime-60 {
						lowHash = lastHash
						bp.lastBlockTime = lastTime
					} else {
						blocksLogger.Warn("Last returned block is old, keeping current low_hash")
					}
				} else {
					blocksLogger.Info("No progress, waiting...")
					time.Sleep(500 * time.Millisecond)
				}
			}

			blocksLogger.Info("New low hash",
				zap.String("hash", lowHash[:8]+"..."),
				zap.Int64("last_block_time", bp.lastBlockTime))
		}
	}
}

// AddBlockToQueue adds a block to the processing queue
// AddBlockToQueue adds a block to the processing queue
func (bp *BlocksProcessor) AddBlockToQueue(blockHash string, block *rpc.Block) error {
	if block == nil {
		return nil
	}

	// Extract parent hashes
	parentHashes := make([]string, 0)
	if len(block.Header.Parents) > 0 && len(block.Header.Parents[0].ParentHashes) > 0 {
		parentHashes = block.Header.Parents[0].ParentHashes
	}

	// VerboseData is a struct, not a pointer — so we cannot compare it to nil
	verbose := block.VerboseData

	// Convert to database block
	dbBlock := &db.Block{
		Hash:                 blockHash,
		AcceptedIDMerkleRoot: block.Header.AcceptedIDMerkleRoot,
		Difficulty:           verbose.Difficulty,
		IsChainBlock:         verbose.IsChainBlock,
		MergeSetBluesHashes:  verbose.MergeSetBluesHashes,
		MergeSetRedsHashes:   verbose.MergeSetRedsHashes,
		SelectedParentHash:   verbose.SelectedParentHash,
		Bits:                 block.Header.Bits,
		BlueScore:            block.Header.BlueScore,
		BlueWork:             block.Header.BlueWork,
		DAAScore:             block.Header.DAAScore,
		HashMerkleRoot:       block.Header.HashMerkleRoot,
		Nonce:                block.Header.Nonce,
		Parents:              parentHashes,
		PruningPoint:         block.Header.PruningPoint,
		Timestamp:            time.Unix(0, block.Header.Timestamp*1000000),
		UTXOCommitment:       block.Header.UTXOCommitment,
		Version:              block.Header.Version,
	}

	bp.queueMutex.Lock()
	// Remove duplicate blocks
	for i, b := range bp.blocksToAdd {
		if b != nil && b.Hash == blockHash {
			bp.blocksToAdd = append(bp.blocksToAdd[:i], bp.blocksToAdd[i+1:]...)
			break
		}
	}

	bp.blocksToAdd = append(bp.blocksToAdd, dbBlock)
	bp.queueMutex.Unlock()

	// If this is the first non-header-only block, set start hash for VCP
	if !bp.startHashSet {
		bp.vcp.SetStartBlock(blockHash, block)
		bp.startHashSet = true
	}

	return nil
}

// AddTxToQueue adds transactions to the processing queue
func (bp *BlocksProcessor) AddTxToQueue(ctx context.Context, blockHash string, block *rpc.Block) error {
	if block.Transactions == nil {
		return nil
	}

	bp.queueMutex.Lock()
	defer bp.queueMutex.Unlock()

	for _, tx := range block.Transactions {
		if tx == nil || tx.VerboseData.TransactionId == "" {
			continue
		}

		txID := tx.VerboseData.TransactionId

		if bp.isTxInQueue(txID) {
			// Update existing transaction's block hash (keep first one)
			for _, t := range bp.txsToAdd {
				if t == nil || t.TransactionID != txID {
					continue
				}
				break
			}
			continue
		}

		txSubnetworkID := ""
		if tx.SubnetworkId != "" {
			txSubnetworkID = tx.SubnetworkId
		}

		dbTx := &db.Transaction{
			SubnetworkID:       txSubnetworkID,
			TransactionID:      txID,
			Hash:               tx.VerboseData.Hash,
			Mass:               tx.VerboseData.Mass,
			BlockHash:          []string{blockHash},
			BlockTime:          tx.VerboseData.BlockTime,
			IsAccepted:         false,
			AcceptingBlockHash: sql.NullString{Valid: false},
			Payload:            sql.NullString{Valid: false},
		}

		if tx.Payload != "" {
			dbTx.Payload = sql.NullString{String: tx.Payload, Valid: true}
		}

		bp.txsToAdd = append(bp.txsToAdd, dbTx)

		blocksLogger.Debug("Queued transaction", zap.String("tx_id", txID))

		// Process outputs and inputs (unchanged)
		for index, output := range tx.Outputs {
			if output == nil {
				continue
			}
			address := ""
			if output.VerboseData.ScriptPublicKeyAddress != "" {
				address = output.VerboseData.ScriptPublicKeyAddress
			}

			if bp.cfg.BalanceEnabled && bp.synced && address != "" {
				bp.addressesMutex.Lock()
				if !bp.containsAddress(address) {
					bp.addressesToUpdate = append(bp.addressesToUpdate, address)
				}
				bp.addressesMutex.Unlock()
			}

			dbOutput := &db.TransactionOutput{
				TransactionID:      txID,
				Index:              index,
				Amount:             output.Amount,
				ScriptPublicKey:    output.ScriptPublicKey.ScriptPublicKey,
				Address:            sql.NullString{String: address, Valid: address != ""},
				ScriptType:         sql.NullString{String: output.VerboseData.ScriptPublicKeyType, Valid: output.VerboseData.ScriptPublicKeyType != ""},
				AcceptingBlockHash: sql.NullString{Valid: false},
			}

			bp.txsOutputsToAdd = append(bp.txsOutputsToAdd, dbOutput)
		}

		// Process inputs (unchanged)
		for index, input := range tx.Inputs {
			if bp.cfg.BalanceEnabled && bp.synced && input != nil && input.PreviousOutpoint.TransactionId != "" {
				prevOutTxID := input.PreviousOutpoint.TransactionId
				prevOutIndex := input.PreviousOutpoint.Index

				go func(ctx context.Context, prevTxID string, prevIdx int) {
					output, err := db.GetTransactionOutputsByPrevious(ctx, prevTxID, prevIdx)
					if err != nil {
						blocksLogger.Error("Failed to get previous output", zap.Error(err))
						return
					}
					if output != nil && output.Address.Valid && output.Address.String != "" {
						bp.addressesMutex.Lock()
						if !bp.containsAddress(output.Address.String) {
							bp.addressesToUpdate = append(bp.addressesToUpdate, output.Address.String)
						}
						bp.addressesMutex.Unlock()
					}
				}(ctx, prevOutTxID, prevOutIndex)
			}

			dbInput := &db.TransactionInput{
				TransactionID:         txID,
				Index:                 index,
				PreviousOutpointHash:  "",
				PreviousOutpointIndex: 0,
				SignatureScript:       "",
				SigOpCount:            0,
			}

			if input != nil {
				if input.PreviousOutpoint.TransactionId != "" {
					dbInput.PreviousOutpointHash = input.PreviousOutpoint.TransactionId
					dbInput.PreviousOutpointIndex = input.PreviousOutpoint.Index
				}
				dbInput.SignatureScript = input.SignatureScript
				dbInput.SigOpCount = input.SigOpCount
			}

			bp.txsInputsToAdd = append(bp.txsInputsToAdd, dbInput)
		}
	}

	return nil
}

// isTxInQueue checks if a transaction is already in the queue (defensive)
func (bp *BlocksProcessor) isTxInQueue(txID string) bool {
	for _, tx := range bp.txsToAdd {
		if tx == nil {
			continue
		}
		if tx.TransactionID == txID {
			return true
		}
	}
	return false
}

// containsAddress checks if an address is already in the balance update list
func (bp *BlocksProcessor) containsAddress(address string) bool {
	for _, addr := range bp.addressesToUpdate {
		if addr == address {
			return true
		}
	}
	return false
}

// takeQueuedBlocks empties the block queue and returns the blocks that were in it
func (bp *BlocksProcessor) takeQueuedBlocks() []*db.Block {
	bp.queueMutex.Lock()
	defer bp.queueMutex.Unlock()

	// Safe extraction while holding the lock
	blocksToCommit := make([]*db.Block, 0, len(bp.blocksToAdd))
	for _, b := range bp.blocksToAdd {
		if b != nil { // Nil guard against past corruption
			blocksToCommit = append(blocksToCommit, b)
		}
	}
	bp.blocksToAdd = make([]*db.Block, 0)
	return blocksToCommit
}

// requeueBlocks puts blocks back to the front of the block queue
func (bp *BlocksProcessor) requeueBlocks(blocks []*db.Block) {
	bp.queueMutex.Lock()
	defer bp.queueMutex.Unlock()
	bp.blocksToAdd = append(blocks, bp.blocksToAdd...)
}

// commitBlocks commits blocks to the database
func (bp *BlocksProcessor) commitBlocks(ctx context.Context, blocksToCommit []*db.Block) error {
	if len(blocksToCommit) == 0 {
		return nil
	}

	blocksLogger.Info("Committing blocks", zap.Int("count", len(blocksToCommit)))

	tx, err := db.GetDB().BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	batchSize := bp.cfg.BlockCommitBatch
	if batchSize <= 0 {
		batchSize = 500
	}

	for i := 0; i < len(blocksToCommit); i += batchSize {
		end := i + batchSize
		if end > len(blocksToCommit) {
			end = len(blocksToCommit)
		}

		batch := blocksToCommit[i:end]
		for _, block := range batch {
			if err := db.InsertBlock(ctx, block); err != nil {
				if !strings.Contains(err.Error(), "duplicate key") {
					blocksLogger.Error("Failed to insert block",
						zap.String("hash", block.Hash),
						zap.Error(err))
					return err
				}
				blocksLogger.Debug("Block already exists", zap.String("hash", block.Hash))
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	blocksLogger.Info("Committed blocks successfully", zap.Int("count", len(blocksToCommit)))
	return nil
}

// commitTransactions commits queued transactions to the database
func (bp *BlocksProcessor) commitTransactions() error {
	bp.queueMutex.Lock()
	if len(bp.txsToAdd) == 0 {
		bp.queueMutex.Unlock()
		return nil
	}

	txs := make([]*db.Transaction, len(bp.txsToAdd))
	copy(txs, bp.txsToAdd)

	outputs := make([]*db.TransactionOutput, len(bp.txsOutputsToAdd))
	copy(outputs, bp.txsOutputsToAdd)

	inputs := make([]*db.TransactionInput, len(bp.txsInputsToAdd))
	copy(inputs, bp.txsInputsToAdd)

	bp.txsToAdd = make([]*db.Transaction, 0)
	bp.txsOutputsToAdd = make([]*db.TransactionOutput, 0)
	bp.txsInputsToAdd = make([]*db.TransactionInput, 0)
	bp.queueMutex.Unlock()

	blocksLogger.Info("Committing transactions", zap.Int("tx_count", len(txs)), zap.Int("output_count", len(outputs)), zap.Int("input_count", len(inputs)))

	ctx := context.Background()
	if err := bp.batchCommitTransactionsWithData(ctx, txs, outputs, inputs); err != nil {
		blocksLogger.Error("Failed to batch commit transactions with data", zap.Error(err))
		// Put them back for the next commit. What was queued again in the meantime must not be there twice:
		// the insert would fail every time.
		bp.queueMutex.Lock()
		kept := make(map[string]bool, len(txs))
		for _, tx := range txs {
			kept[tx.TransactionID] = true
		}
		for _, tx := range bp.txsToAdd {
			if !kept[tx.TransactionID] {
				txs = append(txs, tx)
			}
		}
		for _, output := range bp.txsOutputsToAdd {
			if !kept[output.TransactionID] {
				outputs = append(outputs, output)
			}
		}
		for _, input := range bp.txsInputsToAdd {
			if !kept[input.TransactionID] {
				inputs = append(inputs, input)
			}
		}
		bp.txsToAdd, bp.txsOutputsToAdd, bp.txsInputsToAdd = txs, outputs, inputs
		bp.queueMutex.Unlock()
		return err
	}

	return nil
}

// batchCommitTransactionsWithData commits with batching
func (bp *BlocksProcessor) batchCommitTransactionsWithData(ctx context.Context, txs []*db.Transaction, outputs []*db.TransactionOutput, inputs []*db.TransactionInput) error {
	if len(txs) == 0 {
		return nil
	}

	batchSize := bp.cfg.TxBatchSize
	if batchSize <= 0 {
		batchSize = 500
	}

	// 1. Group all outputs by TransactionID in a single O(N) pass
	outputsByTx := make(map[string][]*db.TransactionOutput)
	for _, out := range outputs {
		if out == nil {
			continue
		}
		outputsByTx[out.TransactionID] = append(outputsByTx[out.TransactionID], out)
	}

	// 2. Group all inputs by TransactionID in a single O(N) pass
	inputsByTx := make(map[string][]*db.TransactionInput)
	for _, in := range inputs {
		if in == nil {
			continue
		}
		inputsByTx[in.TransactionID] = append(inputsByTx[in.TransactionID], in)
	}

	// Keep a list of all transaction IDs processed across all batches
	allTxIDs := make([]string, 0, len(txs))

	// 3. Loop through transactions in batches (only handles data insertion)
	for i := 0; i < len(txs); i += batchSize {
		end := i + batchSize
		if end > len(txs) {
			end = len(txs)
		}

		batchTxs := txs[i:end]

		batchOutputs := make([]*db.TransactionOutput, 0, len(batchTxs)*5)
		batchInputs := make([]*db.TransactionInput, 0, len(batchTxs)*5)

		for _, t := range batchTxs {
			if t == nil {
				continue
			}
			allTxIDs = append(allTxIDs, t.TransactionID)

			if outs, found := outputsByTx[t.TransactionID]; found {
				batchOutputs = append(batchOutputs, outs...)
			}
			if ins, found := inputsByTx[t.TransactionID]; found {
				batchInputs = append(batchInputs, ins...)
			}
		}

		// 4. Batch Insert Transactions
		if err := db.InsertTransactionsBatch(ctx, batchTxs); err != nil {
			blocksLogger.Error("Failed to batch insert transactions", zap.Error(err))
			return err
		}

		// 5. Batch Insert Outputs
		if err := db.InsertTransactionOutputsBatch(ctx, batchOutputs); err != nil {
			blocksLogger.Warn("Failed to batch insert outputs - continuing", zap.Error(err))
		}

		// 6. Batch Insert Inputs
		if err := db.InsertTransactionInputsBatch(ctx, batchInputs); err != nil {
			blocksLogger.Warn("Failed to batch insert inputs - continuing", zap.Error(err))
		}

		blocksLogger.Info("Committed transaction row data batch",
			zap.Int("batch", i/batchSize+1),
			zap.Int("count", len(batchTxs)))
	}

	// 7. Execute mapping creation in-memory using fast application loops
	if len(allTxIDs) > 0 {
		blocksLogger.Info("Compiling address mappings in-memory...", zap.Int("total_txs", len(txs)))

		// Map for quick transaction block_time lookups
		txTimeMap := make(map[string]int64, len(txs))
		for _, t := range txs {
			if t != nil {
				txTimeMap[t.TransactionID] = t.BlockTime
			}
		}

		var mappingsToInsert []*db.TransactionAddressMapping

		// Loop 1: Map addresses directly from the outputs payload
		for _, out := range outputs {
			// Fix: Check out.Address.Valid and ensure the underlying string isn't empty
			if out == nil || !out.Address.Valid || out.Address.String == "" {
				continue
			}
			if blockTime, found := txTimeMap[out.TransactionID]; found {
				mappingsToInsert = append(mappingsToInsert, &db.TransactionAddressMapping{
					TransactionID: out.TransactionID,
					Address:       out.Address.String, // Fix: Use the underlying .String value
					BlockTime:     blockTime,
				})
			}
		}

		// Loop 2: Map addresses from inputs by matching them against previous output points
		// First, compile a fast key lookup for all outputs available to this block processor sync
		outputLookup := make(map[string]string) // Key format: "hash_index" -> Address
		for _, out := range outputs {
			// Fix: Check out.Address.Valid and ensure the underlying string isn't empty
			if out != nil && out.Address.Valid && out.Address.String != "" {
				key := fmt.Sprintf("%s_%d", out.TransactionID, out.Index)
				outputLookup[key] = out.Address.String // Fix: Store the underlying string
			}
		}

		for _, in := range inputs {
			if in == nil {
				continue
			}
			// Look up the spending target details from our synced block context
			lookupKey := fmt.Sprintf("%s_%d", in.PreviousOutpointHash, in.PreviousOutpointIndex)
			if sourceAddress, found := outputLookup[lookupKey]; found {
				if blockTime, ok := txTimeMap[in.TransactionID]; ok {
					mappingsToInsert = append(mappingsToInsert, &db.TransactionAddressMapping{
						TransactionID: in.TransactionID,
						Address:       sourceAddress,
						BlockTime:     blockTime,
					})
				}
			}
		}

		// Bulk Insert compiled collection straight to DB without any Joins
		if len(mappingsToInsert) > 0 {
			blocksLogger.Info("Bulk inserting relational address mappings", zap.Int("count", len(mappingsToInsert)))
			if err := db.InsertAddressMappingsBatch(ctx, mappingsToInsert); err != nil {
				blocksLogger.Warn("Failed to bulk save relational mappings", zap.Error(err))
			}
		}
		blocksLogger.Info("Successfully finished relational address mapping step.")
	}

	return nil
}

// commitBalances commits balance updates
func (bp *BlocksProcessor) commitBalances() {
	if len(bp.addressesToUpdate) == 0 {
		return
	}

	bp.addressesMutex.Lock()
	addresses := make([]string, len(bp.addressesToUpdate))
	copy(addresses, bp.addressesToUpdate)
	bp.addressesToUpdate = make([]string, 0)
	bp.addressesMutex.Unlock()

	if len(addresses) == 0 {
		return
	}

	// Remove duplicates
	uniqueAddresses := make(map[string]bool)
	for _, addr := range addresses {
		uniqueAddresses[addr] = true
	}

	uniqueList := make([]string, 0, len(uniqueAddresses))
	for addr := range uniqueAddresses {
		uniqueList = append(uniqueList, addr)
	}

	blocksLogger.Info("Enqueueing addresses for balance update", zap.Int("count", len(uniqueList)))

	// Enqueue for background processing
	if bp.balance != nil {
		bp.balance.EnqueueBalanceUpdates(uniqueList)
	}
}

// IsTxIDInQueue checks if a transaction ID is already in the queue
func (bp *BlocksProcessor) IsTxIDInQueue(txID string) bool {
	for _, tx := range bp.txsToAdd {
		if tx.TransactionID == txID {
			return true
		}
	}
	return false
}
