// Package processor provides virtual chain processing functionality
package processor

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HoosatNetwork/htn-db-filler-go/internal/db"
	"github.com/HoosatNetwork/htn-db-filler-go/internal/helper"
	"github.com/HoosatNetwork/htn-db-filler-go/internal/rpc"
	"go.uber.org/zap"
)

var (
	vcpLogger *zap.Logger
)

func init() {
	var err error
	vcpLogger, err = zap.NewProduction()
	if err != nil {
		panic(err)
	}
}

// committedMarginBlueScore is how far below the chain block that BlocksProcessor committed last a block has
// to be before it counts as walked past: the blocks nearest to it can still be queued.
const committedMarginBlueScore = 1000

// offChainMessage is in the node's error when it refuses a start block that is too far off the selected
// parent chain.
const offChainMessage = "off the selected parent chain"

// VirtualChainProcessor handles virtual chain processing
type VirtualChainProcessor struct {
	// committedChainBlock is the chain block BlocksProcessor has committed last since the program started.
	// The database cannot tell this: it may hold later blocks from an earlier run.
	committedChainBlock atomic.Pointer[string]

	client      *rpc.HTNDMultiClient
	startHash   string
	startBlock  *rpc.Block
	vcpResponse *rpc.VirtualSelectedParentChainResponse
	mutex       sync.Mutex
}

// NewVirtualChainProcessor creates a new VirtualChainProcessor
func NewVirtualChainProcessor(client *rpc.HTNDMultiClient, startHash string) *VirtualChainProcessor {
	return &VirtualChainProcessor{
		client:    client,
		startHash: startHash,
	}
}

// SetStartBlock sets the start block for virtual chain processing
func (vcp *VirtualChainProcessor) SetStartBlock(blockHash string, block *rpc.Block) {
	vcp.mutex.Lock()
	defer vcp.mutex.Unlock()
	vcp.startHash = blockHash
	vcp.startBlock = block
}

// SetCommittedChainBlock records the chain block that BlocksProcessor has committed last
func (vcp *VirtualChainProcessor) SetCommittedChainBlock(blockHash string) {
	vcp.committedChainBlock.Store(&blockHash)
}

// YieldToDatabase processes the virtual chain and updates the database
func (vcp *VirtualChainProcessor) YieldToDatabase(ctx context.Context) error {
	vcp.mutex.Lock()
	defer vcp.mutex.Unlock()

	if vcp.startBlock == nil {
		vcpLogger.Error("Start block eithern nil or header only.")
		return nil
	}

	vcpLogger.Info("VCP requested with start hash", zap.String("hash", vcp.startHash))

	// Get virtual chain
	resp, err := vcp.client.GetVirtualSelectedParentChain(ctx, vcp.startHash)
	if err != nil {
		vcpLogger.Error("Failed to get virtual selected parent chain", zap.Error(err))
		if strings.Contains(err.Error(), offChainMessage) {
			return vcp.leaveAbandonedChain(ctx)
		}
		return err
	}

	vcp.vcpResponse = resp

	if resp.Error != nil {
		vcpLogger.Info("getVirtualSelectedParentChain error", zap.String("message", resp.Error.Message))
		vcp.vcpResponse = nil
		if strings.Contains(resp.Error.Message, offChainMessage) {
			return vcp.leaveAbandonedChain(ctx)
		}
		time.Sleep(10 * time.Second)
		return nil
	}

	vcpLogger.Info("Got VCP response",
		zap.Int("accepted_tx_count", len(resp.AcceptedTransactionIds)),
		zap.Int("added_chain_blocks", len(resp.AddedChainBlockHashes)),
		zap.Int("removed_chain_blocks", len(resp.RemovedChainBlockHashes)))

	// Update transactions in database
	if err := vcp.updateTransactionsInDB(ctx); err != nil {
		vcpLogger.Error("Failed to update transactions in DB", zap.Error(err))
		return err
	}

	return nil
}

// getBlock reads a block from the node. Over HTTP a block the node does not have comes back as nil without an error.
func (vcp *VirtualChainProcessor) getBlock(ctx context.Context, hash string) (*rpc.Block, error) {
	block, err := vcp.client.GetBlock(ctx, hash, false)
	if err == nil && block == nil {
		err = fmt.Errorf("block %s not found", hash)
	}
	return block, err
}

// leaveAbandonedChain goes on from a start block that the node refuses because too many chain blocks were
// removed since it. It walks down that abandoned chain to the block where it left the current one, undoes what
// its blocks accepted, and moves the start point there.
func (vcp *VirtualChainProcessor) leaveAbandonedChain(ctx context.Context) error {
	removed := make([]string, 0)
	hash := vcp.startHash
	for {
		block, err := vcp.getBlock(ctx, hash)
		if err != nil {
			return err
		}
		if block.VerboseData.IsChainBlock {
			break
		}
		removed = append(removed, hash)
		hash = block.VerboseData.SelectedParentHash
	}
	if err := vcp.updateAcceptedTransactionsWithGroups(ctx, nil, removed); err != nil {
		return err
	}
	vcpLogger.Warn("The start block is on an abandoned chain, switching to the block where it left the current chain",
		zap.String("from", vcp.startHash), zap.Int("abandoned_chain_blocks", len(removed)), zap.String("to", hash))
	vcp.setStartHash(hash)
	return nil
}

// setStartHash moves the start point and saves it
func (vcp *VirtualChainProcessor) setStartHash(hash string) {
	if err := helper.Set("vspc_last_start_hash", hash); err != nil {
		vcpLogger.Error("Failed to save the start point", zap.Error(err))
	}
	vcp.startHash = hash
}

// acceptedGroup mirrors Python's tuple layout: (acceptingBlockHash, []acceptedTransactionIds)
type acceptedGroup struct {
	AcceptingBlockHash string
	TransactionIDs     []string
}

// updateTransactionsInDB updates transaction acceptance status in the database
func (vcp *VirtualChainProcessor) updateTransactionsInDB(ctx context.Context) error {
	vcpLogger.Info("Checking vcpResponse isnot nil")
	if vcp.vcpResponse == nil {
		vcpLogger.Warn("Skipping transaction updates; vcpResponse is nil")
		return nil
	}

	resp := vcp.vcpResponse

	// Read before the blocks are looked up: a block committed after that is not missing
	committedChainBlock := vcp.committedChainBlock.Load()

	// Mirrors Python's structure: accepted_ids = []
	acceptedIds := make([]acceptedGroup, 0)
	rejectedBlocks := make([]string, 0)
	lastKnownChainBlock := ""

	// Build parent chain blocks list
	parentChainBlocks := make([]string, 0)
	if len(resp.AcceptedTransactionIds) > 0 {
		vcpLogger.Info("Check parent Chain blocks from accepted transactions")
		for _, txDict := range resp.AcceptedTransactionIds {
			if txDict.AcceptingBlockHash != "" {
				parentChainBlocks = append(parentChainBlocks, txDict.AcceptingBlockHash)
			}
		}

		vcpLogger.Info("Processing parent chain blocks",
			zap.Int("total_parent_chain_blocks", len(parentChainBlocks)),
			zap.Int("total_accepted_tx_structures", len(resp.AcceptedTransactionIds)))

		// 1. Find intersection of database blocks and virtual parent chain
		blocksInDB := make(map[string]bool)
		blockHashes := parentChainBlocks
		batchSize := 500

		for i := 0; i < len(blockHashes); i += batchSize {
			end := i + batchSize
			if end > len(blockHashes) {
				end = len(blockHashes)
			}
			batch := blockHashes[i:end]

			vcpLogger.Debug("Fetching database block batch", zap.Int("start", i), zap.Int("end", end))
			blocks, err := db.GetBlocksByHashes(ctx, batch)
			if err != nil {
				vcpLogger.Error("Failed to get blocks from database", zap.Error(err))
				return err
			}

			for _, block := range blocks {
				blocksInDB[block.Hash] = true
			}
		}

		vcpLogger.Debug("Database block lookup map prepared", zap.Int("found_count", len(blocksInDB)))

		// 2. Go through all acceptedTransactionIds
		for _, txDict := range resp.AcceptedTransactionIds {
			acceptingBlockHash := txDict.AcceptingBlockHash

			// Skips block if not found in database (matches Python's `continue`)
			if !blocksInDB[acceptingBlockHash] {
				continue
			}

			// Append the block hash and its associated transaction strings cleanly
			acceptedIds = append(acceptedIds, acceptedGroup{
				AcceptingBlockHash: acceptingBlockHash,
				TransactionIDs:     txDict.AcceptedTransactionIds,
			})

			lastKnownChainBlock = acceptingBlockHash

			// Checks the length of accepted block entries (mirrors Python's cap)
			if len(acceptedIds) >= 1500 {
				vcpLogger.Info("Length of accepted ids reached limit", zap.Int("count", len(acceptedIds)))
				break
			}
		}

		// Add rejected blocks if needed
		if len(resp.RemovedChainBlockHashes) > 0 {
			rejectedBlocks = append(rejectedBlocks, resp.RemovedChainBlockHashes...)
		}
		vcpLogger.Info("VCP reorg specs collected",
			zap.Int("accepted_blocks_count", len(acceptedIds)),
			zap.Int("removed_chain_blocks", len(rejectedBlocks)))

		// 3. Process DB updates using the precise paired maps
		if err := vcp.updateAcceptedTransactionsWithGroups(ctx, acceptedIds, rejectedBlocks); err != nil {
			vcpLogger.Error("Failed to update transactions in database", zap.Error(err))
			return err
		}

		// Clear the current response
		vcp.vcpResponse = nil

		// Mark last known/processed as start point for the next query
		if lastKnownChainBlock != "" {
			vcpLogger.Info("Setting new start point for VCP", zap.String("hash", lastKnownChainBlock))
			vcp.setStartHash(lastKnownChainBlock)
		} else if len(parentChainBlocks) > 0 {
			return vcp.skipMissingChainBlocks(ctx, committedChainBlock, parentChainBlocks[len(parentChainBlocks)-1])
		}
	} else {
		vcpLogger.Info("No new accepted transaction IDs found in VCP response")
	}

	return nil
}

// skipMissingChainBlocks moves the start point to the last chain block of an answer none of whose blocks is
// stored. The node limits the length of an answer, so with the start point left where it is, a longer run
// of missing chain blocks would give the same answer forever. It waits while BlocksProcessor may still
// store the blocks: it is past them once it has committed a later block of the current chain.
func (vcp *VirtualChainProcessor) skipMissingChainBlocks(ctx context.Context, committedChainBlock *string, lastReceived string) error {
	if committedChainBlock == nil {
		return nil
	}
	committed, err := vcp.getBlock(ctx, *committedChainBlock)
	if err != nil {
		return err
	}
	block, err := vcp.getBlock(ctx, lastReceived)
	if err != nil {
		return err
	}
	if !committed.VerboseData.IsChainBlock || !block.VerboseData.IsChainBlock ||
		block.Header.BlueScore+committedMarginBlueScore >= committed.Header.BlueScore {
		return nil
	}
	vcpLogger.Warn("None of the received chain blocks is stored and the block processing is past them, skipping them",
		zap.String("from", vcp.startHash), zap.String("to", lastReceived),
		zap.Int64("blue_score", block.Header.BlueScore))
	vcp.setStartHash(lastReceived)
	return nil
}

// updateAcceptedTransactionsWithGroups executes batch operations directly referencing exact block pairs
func (vcp *VirtualChainProcessor) updateAcceptedTransactionsWithGroups(ctx context.Context, acceptedGroups []acceptedGroup, rejectedBlocks []string) error {
	// Step A: Handle rejected blocks (Set is_accepted=False, accepting_block_hash=NULL)
	if len(rejectedBlocks) > 0 {
		batchSize := 500
		var totalRejectedTXs int64 = 0
		for i := 0; i < len(rejectedBlocks); i += batchSize {
			end := i + batchSize
			if end > len(rejectedBlocks) {
				end = len(rejectedBlocks)
			}
			batch := rejectedBlocks[i:end]

			affected, err := db.UpdateTransactionAcceptedByBlock(ctx, batch, false) // false sets is_accepted=false, block=NULL
			if err != nil {
				vcpLogger.Error("Failed to reset rejected block batch", zap.Error(err))
				return err
			}
			totalRejectedTXs += affected
		}
		vcpLogger.Info("Set is_accepted=False for transactions", zap.Int64("count", totalRejectedTXs))
	}

	// Step B: Handle accepted transactions matching Python's per-block nested loop chunks
	var totalAcceptedTXs int64 = 0
	batchSize := 500

	for _, group := range acceptedGroups {
		if len(group.TransactionIDs) == 0 {
			continue
		}

		// Chunk individual transaction arrays inside each block setup
		for i := 0; i < len(group.TransactionIDs); i += batchSize {
			end := i + batchSize
			if end > len(group.TransactionIDs) {
				end = len(group.TransactionIDs)
			}
			chunk := group.TransactionIDs[i:end]

			affected, err := db.UpdateTransactionAccepted(ctx, chunk, true, group.AcceptingBlockHash) // true sets is_accepted=true, block=hash
			if err != nil {
				vcpLogger.Error("Failed to set accepted status on tx chunk",
					zap.String("block", group.AcceptingBlockHash),
					zap.Error(err))
				return err
			}
			totalAcceptedTXs += affected
		}
	}

	vcpLogger.Info("Set is_accepted=True for transactions", zap.Int64("count", totalAcceptedTXs))
	return nil
}

// GetStartHash returns the current start hash
func (vcp *VirtualChainProcessor) GetStartHash() string {
	vcp.mutex.Lock()
	defer vcp.mutex.Unlock()
	return vcp.startHash
}

// ProcessVCP processes the virtual chain periodically
func (vcp *VirtualChainProcessor) ProcessVCP(ctx context.Context, interval time.Duration) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
			if err := vcp.YieldToDatabase(ctx); err != nil {
				vcpLogger.Error("Failed to process VCP", zap.Error(err))
			}
		}
	}
}

// BlockReorgInfo contains information about block reorganization
type BlockReorgInfo struct {
	AddedChainBlockHashes   []string
	RemovedChainBlockHashes []string
}

// GetBlockReorgInfo returns the block reorganization information from the last VCP response
func (vcp *VirtualChainProcessor) GetBlockReorgInfo() *BlockReorgInfo {
	vcp.mutex.Lock()
	defer vcp.mutex.Unlock()

	if vcp.vcpResponse == nil {
		return nil
	}

	return &BlockReorgInfo{
		AddedChainBlockHashes:   vcp.vcpResponse.AddedChainBlockHashes,
		RemovedChainBlockHashes: vcp.vcpResponse.RemovedChainBlockHashes,
	}
}

// GetAcceptedTransactionIds returns the accepted transaction IDs from the last VCP response
func (vcp *VirtualChainProcessor) GetAcceptedTransactionIds() []*rpc.AcceptedTxDict {
	vcp.mutex.Lock()
	defer vcp.mutex.Unlock()

	if vcp.vcpResponse == nil {
		return nil
	}

	return vcp.vcpResponse.AcceptedTransactionIds
}
