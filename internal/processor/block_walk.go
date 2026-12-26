package processor

import (
	"fmt"
	"slices"
	"strings"

	"github.com/HoosatNetwork/htn-db-filler-go/internal/rpc"
)

// recentBlocksSize is about an hour of blocks at 5 blocks per second
const recentBlocksSize = 20000

// recentBlocks remembers the newest queued blocks, so that a block that the node serves again is not stored again
type recentBlocks struct {
	hashes map[string]bool
	order  []string
}

// add returns false if the block is remembered already
func (r *recentBlocks) add(hash string) bool {
	if r.hashes[hash] {
		return false
	}
	if r.hashes == nil {
		r.hashes = make(map[string]bool)
	}
	r.hashes[hash] = true
	r.order = append(r.order, hash)
	if len(r.order) > recentBlocksSize {
		delete(r.hashes, r.order[0])
		r.order = r.order[1:]
	}
	return true
}

// virtualBlockHash is the hash that the node lists as a child of the tips that the next block will have as parents.
// The only one of them on the chain is the last block of the chain. No block with this hash exists.
var virtualBlockHash = strings.Repeat("f", 64)

// mergeSet returns the merge set of a block, its selected parent included
func mergeSet(block *rpc.Block) []string {
	return slices.Concat(block.VerboseData.MergeSetBluesHashes, block.VerboseData.MergeSetRedsHashes)
}

// resumePoint returns the low hash for the getBlocks request that follows the given window, and the blocks that the
// window lacks and that have to be stored before the walk continues from there.
//
// The node leaves the whole past of the low hash out of a window. A block of that past that was not served is never
// served later, so the walk may continue only from a block whose past is complete: not from a tip, and not from the
// last block of a window. It has to be a chain block, because the node moves any other low hash back to the chain
// and can then serve the same window again. The Python filler follows the same rule.
//
// The low hash is returned again if there is no chain block above it yet.
func resumePoint(lowHash string, window *rpc.GetBlocksResponse,
	getBlock func(hash string, includeTransactions bool) (*rpc.Block, error),
) (string, []*BlockInfo, error) {
	fetch := func(hash string, includeTransactions bool) (*rpc.Block, error) {
		block, err := getBlock(hash, includeTransactions)
		if err != nil {
			return nil, fmt.Errorf("get block %s: %w", hash, err)
		}
		if block == nil {
			return nil, fmt.Errorf("get block %s: the node returned no block", hash)
		}
		return block, nil
	}

	served := make(map[string]*rpc.Block, len(window.Blocks))
	for i, block := range window.Blocks {
		served[window.BlockHashes[i]] = block
	}

	// The node builds the window from the nearest chain block at or below the low hash. The blocks from there up to
	// the low hash are stored already.
	stored := make(map[string]bool)
	anchor := lowHash
	for {
		stored[anchor] = true
		block := served[anchor]
		if block == nil {
			var err error
			if block, err = fetch(anchor, false); err != nil {
				return "", nil, err
			}
		}
		if block.VerboseData.IsChainBlock {
			break
		}
		for _, hash := range mergeSet(block) {
			stored[hash] = true
		}
		anchor = block.VerboseData.SelectedParentHash
	}

	// missingBelow returns the blocks that are neither stored nor served in the past of a block, or false if the
	// window does not hold the selected parents that lead from the block to a stored one.
	missingBelow := func(hash string) ([]string, bool) {
		var missing []string
		for !stored[hash] {
			block := served[hash]
			if block == nil {
				return nil, false
			}
			for _, member := range mergeSet(block) {
				if !stored[member] && served[member] == nil && !slices.Contains(missing, member) {
					missing = append(missing, member)
				}
			}
			hash = block.VerboseData.SelectedParentHash
		}
		return missing, true
	}

	// Take the highest chain block of the window that lacks the fewest blocks.
	next := ""
	var missing []string
	for hash, block := range served {
		if stored[hash] || !block.VerboseData.IsChainBlock {
			continue
		}
		lacks, ok := missingBelow(hash)
		if !ok {
			continue
		}
		if next == "" || len(lacks) < len(missing) ||
			len(lacks) == len(missing) && block.Header.BlueScore > served[next].Header.BlueScore {
			next, missing = hash, lacks
		}
	}

	var fetched []*BlockInfo
	if next == "" {
		anchorBlock, err := fetch(anchor, false)
		if err != nil {
			return "", nil, err
		}
		if !anchorBlock.VerboseData.IsChainBlock {
			return "", nil, fmt.Errorf("block %s left the chain", anchor)
		}
		if slices.Contains(anchorBlock.VerboseData.ChildrenHashes, virtualBlockHash) {
			return lowHash, nil, nil
		}
		// The node stopped the window before the next chain block, so ask for that block.
		for _, hash := range anchorBlock.VerboseData.ChildrenHashes {
			child, err := fetch(hash, false)
			if err != nil {
				return "", nil, err
			}
			if !child.VerboseData.IsChainBlock || child.VerboseData.SelectedParentHash != anchor {
				continue
			}
			if child, err = fetch(hash, true); err != nil {
				return "", nil, err
			}
			next = hash
			served[hash] = child
			fetched = append(fetched, &BlockInfo{BlockHash: hash, Block: child})
			break
		}
		// The low hash itself is found if the chain left it and came back since the window was served.
		if next == "" || next == lowHash {
			return "", nil, fmt.Errorf("block %s has no chain block above it", anchor)
		}
		missing, _ = missingBelow(next)
	}

	for _, hash := range missing {
		block, err := fetch(hash, true)
		if err != nil {
			return "", nil, err
		}
		fetched = append(fetched, &BlockInfo{BlockHash: hash, Block: block})
	}
	return next, fetched, nil
}
