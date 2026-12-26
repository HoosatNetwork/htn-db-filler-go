package processor

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/HoosatNetwork/htn-db-filler-go/internal/rpc"
)

// testDAG answers like the node does (GetHashesBetween and getBlocks in HTND)
type testDAG struct {
	hashes   []string // parents before children
	blocks   map[string]*rpc.Block
	past     map[string]map[string]bool
	children map[string][]string
	selected string // the virtual selected parent
}

func (d *testDAG) add(parents ...string) string {
	hash := fmt.Sprintf("block-%05d", len(d.hashes))
	block := &rpc.Block{}
	past := map[string]bool{}
	for _, parent := range parents {
		past[parent] = true
		for ancestor := range d.past[parent] {
			past[ancestor] = true
		}
		if sp := block.VerboseData.SelectedParentHash; sp == "" || d.score(parent) > d.score(sp) {
			block.VerboseData.SelectedParentHash = parent
		}
	}
	sp := block.VerboseData.SelectedParentHash
	for _, ancestor := range d.hashes {
		if past[ancestor] && !d.past[sp][ancestor] {
			block.VerboseData.MergeSetBluesHashes = append(block.VerboseData.MergeSetBluesHashes, ancestor)
		}
	}
	// Three blocks beside the selected parent are blue at most, so a long side branch adds little.
	block.Header.BlueScore = d.score(sp) + int64(min(4, len(mergeSet(block))))
	d.hashes, d.blocks[hash], d.past[hash] = append(d.hashes, hash), block, past
	for _, parent := range parents {
		d.children[parent] = append(d.children[parent], hash)
	}
	if d.selected == "" || d.score(hash) > d.score(d.selected) {
		d.selected = hash
	}
	return hash
}

func (d *testDAG) score(hash string) int64 {
	if block := d.blocks[hash]; block != nil {
		return block.Header.BlueScore
	}
	return 0
}

func (d *testDAG) onChain(hash string) bool {
	for current := d.selected; current != ""; current = d.blocks[current].VerboseData.SelectedParentHash {
		if current == hash {
			return true
		}
	}
	return false
}

func (d *testDAG) block(hash string, _ bool) (*rpc.Block, error) {
	block := *d.blocks[hash]
	block.VerboseData.IsChainBlock = d.onChain(hash)
	block.VerboseData.ChildrenHashes = d.children[hash]
	if len(d.children[hash]) == 0 {
		block.VerboseData.ChildrenHashes = append(slices.Clone(d.children[hash]), virtualBlockHash)
	}
	return &block, nil
}

func (d *testDAG) window(low string, limit int) *rpc.GetBlocksResponse {
	anchor := low
	for !d.onChain(anchor) {
		anchor = d.blocks[anchor].VerboseData.SelectedParentHash
	}
	inPast := func(hash, of string) bool { return hash == of || d.past[of][hash] }
	served, visited, queue, cut := []string{}, map[string]bool{}, []string{anchor}, false
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		for _, child := range d.children[current] {
			if inPast(child, d.selected) && !visited[child] {
				visited[child] = true
				queue = append(queue, child)
			}
		}
		if current == anchor {
			continue
		}
		if cut = len(served) > limit; cut {
			break
		}
		for _, hash := range append(mergeSet(d.blocks[current]), current) {
			if !inPast(hash, low) && !slices.Contains(served, hash) {
				served = append(served, hash)
			}
		}
	}
	slices.SortFunc(served, func(a, b string) int { return int(d.score(a) - d.score(b)) })
	if !cut {
		for _, hash := range d.hashes {
			if !inPast(hash, d.selected) && hash != low {
				served = append(served, hash)
			}
		}
	}
	response := &rpc.GetBlocksResponse{BlockHashes: append([]string{low}, served...)}
	for _, hash := range response.BlockHashes {
		block, _ := d.block(hash, true)
		response.Blocks = append(response.Blocks, block)
	}
	return response
}

// TestWalkStoresEveryBlock grows a DAG with parallel blocks and competing branches while it is walked. Every block
// in the past of the virtual selected parent has to be stored in the end.
func TestWalkStoresEveryBlock(t *testing.T) {
	windowsWithGaps := 0
	for seed := int64(0); seed < 150; seed++ {
		random := rand.New(rand.NewSource(seed))
		d := &testDAG{blocks: map[string]*rpc.Block{}, past: map[string]map[string]bool{}, children: map[string][]string{}}
		genesis := d.add()
		branches := [][]string{{genesis}, {genesis}}
		grow := func(blocks int) {
			branch := random.Intn(2) // the other branch is unknown to the miners of this one
			for range blocks {
				tips := branches[branch]
				parents := slices.Clone(tips[max(0, len(tips)-1-random.Intn(4)):])
				if len(parents) > 1 && random.Intn(2) == 0 {
					parents = parents[:len(parents)-1] // a block that is mined next to the newest one
				}
				branches[branch] = append(tips, d.add(parents...))
			}
			if random.Intn(3) == 0 {
				// A block that merges the other branch, but is not on the chain itself
				tips := branches[branch]
				side := d.add(tips[len(tips)-1], branches[1-branch][len(branches[1-branch])-1])
				for range 6 {
					tips = append(tips, d.add(tips[len(tips)-1]))
				}
				branches[branch] = append(tips, d.add(tips[len(tips)-1], side))
			}
			if random.Intn(6) == 0 {
				merged := d.add(branches[0][len(branches[0])-1], branches[1][len(branches[1])-1])
				branches = [][]string{{merged}, {merged}}
			}
		}

		stored, low, limit := map[string]bool{}, genesis, 5+random.Intn(20)
		grow(100)
		for round, idle := 0, 0; idle < 3; round++ {
			if round > 5000 {
				t.Fatalf("seed %d: the walk does not reach the tip", seed)
			}
			if round < 40 {
				grow(random.Intn(12))
			}
			window, grown := d.window(low, limit), round < 40 && random.Intn(3) == 0
			if grown {
				grow(random.Intn(40)) // the DAG changes between the requests
			}
			next, missing, err := resumePoint(low, window, d.block)
			if err != nil && !grown {
				t.Fatalf("seed %d: %s", seed, err)
			}
			if err != nil {
				next = low
			}
			for _, hash := range window.BlockHashes {
				stored[hash] = true
			}
			for _, blockInfo := range missing {
				stored[blockInfo.BlockHash] = true
			}
			if len(missing) > 0 {
				windowsWithGaps++
			}
			if next == low && round >= 40 {
				idle++
			}
			low = next
		}
		for hash := range d.past[d.selected] {
			if !stored[hash] {
				t.Fatalf("seed %d: block %s was not stored", seed, hash)
			}
		}
		if !stored[d.selected] {
			t.Fatalf("seed %d: the virtual selected parent was not stored", seed)
		}
	}
	if windowsWithGaps == 0 {
		t.Error("no window lacked a block, so fetching such blocks was not tested")
	}
}

// TestMissingBlocksAreFetched has a window from a low hash that is not on the chain. Its chain block also merges a
// block that the window does not hold.
func TestMissingBlocksAreFetched(t *testing.T) {
	block := func(chain bool, mergeSet ...string) *rpc.Block {
		b := &rpc.Block{}
		b.VerboseData.IsChainBlock = chain
		b.VerboseData.SelectedParentHash = mergeSet[0]
		b.VerboseData.MergeSetBluesHashes = mergeSet
		return b
	}
	blocks := map[string]*rpc.Block{
		"anchor": block(true, "genesis"),
		"stored": block(false, "genesis"),
		"low":    block(false, "anchor", "stored"),
		"lost":   block(false, "genesis"),
		"next":   block(true, "anchor", "stored", "low", "lost"),
	}
	window := &rpc.GetBlocksResponse{BlockHashes: []string{"low", "next"}, Blocks: []*rpc.Block{blocks["low"], blocks["next"]}}
	next, missing, err := resumePoint("low", window, func(hash string, _ bool) (*rpc.Block, error) {
		return blocks[hash], nil
	})
	if err != nil || next != "next" || len(missing) != 1 || missing[0].BlockHash != "lost" || missing[0].Block != blocks["lost"] {
		t.Fatalf("got %q with %d missing blocks, error %v", next, len(missing), err)
	}

	delete(blocks, "lost")
	if _, _, err := resumePoint("low", window, func(hash string, _ bool) (*rpc.Block, error) {
		return blocks[hash], nil
	}); err == nil {
		t.Fatal("the walk must not pass a block that the node does not return")
	}
}

// TestWindowReachesTheTipPastAGap has a window that holds the virtual selected parent, because a side block leads
// to it, but not the chain block "second". The low hash is not on the chain and has merged "first".
func TestWindowReachesTheTipPastAGap(t *testing.T) {
	block := func(chain bool, mergeSet ...string) *rpc.Block {
		b := &rpc.Block{}
		b.VerboseData.IsChainBlock = chain
		b.VerboseData.SelectedParentHash = mergeSet[0]
		b.VerboseData.MergeSetBluesHashes = mergeSet
		return b
	}
	blocks := map[string]*rpc.Block{
		"anchor": block(true, "genesis"),
		"low":    block(false, "anchor", "first"),
		"side":   block(false, "anchor"),
		"first":  block(true, "anchor"),
		"second": block(true, "first"),
		"third":  block(true, "second"),
		"tip":    block(true, "third", "side"),
	}
	blocks["anchor"].VerboseData.ChildrenHashes = []string{"side", "low", "first"}
	window := &rpc.GetBlocksResponse{BlockHashes: []string{"low", "side", "third", "tip"}}
	for _, hash := range window.BlockHashes {
		window.Blocks = append(window.Blocks, blocks[hash])
	}
	next, _, err := resumePoint("low", window, func(hash string, _ bool) (*rpc.Block, error) {
		return blocks[hash], nil
	})
	if err != nil || next != "first" {
		t.Fatalf("the walk continues from %q, error %v", next, err)
	}
}

// TestChainComesBackToTheLowHash has a window from the moment when the low hash was not on the chain.
func TestChainComesBackToTheLowHash(t *testing.T) {
	block := func(chain bool, children ...string) *rpc.Block {
		b := &rpc.Block{}
		b.VerboseData.IsChainBlock = chain
		b.VerboseData.SelectedParentHash = "parent"
		b.VerboseData.ChildrenHashes = children
		return b
	}
	blocks := map[string]*rpc.Block{"parent": block(true, "low"), "low": block(true, "next"), "next": block(true)}
	window := &rpc.GetBlocksResponse{BlockHashes: []string{"low"}, Blocks: []*rpc.Block{block(false)}}
	if next, _, err := resumePoint("low", window, func(hash string, _ bool) (*rpc.Block, error) {
		return blocks[hash], nil
	}); err == nil {
		t.Fatalf("the walk takes %q for the end of the chain", next)
	}
}

// TestLowHashLeavesTheChain has a low hash that was the end of the chain when the window was served.
func TestLowHashLeavesTheChain(t *testing.T) {
	served, now := &rpc.Block{}, &rpc.Block{}
	served.VerboseData.IsChainBlock = true
	now.VerboseData.ChildrenHashes = []string{virtualBlockHash}
	window := &rpc.GetBlocksResponse{BlockHashes: []string{"low"}, Blocks: []*rpc.Block{served}}
	if next, _, err := resumePoint("low", window, func(string, bool) (*rpc.Block, error) { return now, nil }); err == nil {
		t.Fatalf("the walk takes %q for the end of the chain", next)
	}
}

func TestRecentBlocks(t *testing.T) {
	recent := &recentBlocks{}
	if !recent.add("a") || recent.add("a") {
		t.Fatal("a block must be new once")
	}
	for i := range recentBlocksSize {
		recent.add(fmt.Sprint(i))
	}
	if len(recent.hashes) != recentBlocksSize || !recent.add("a") {
		t.Fatalf("%d blocks remembered, the oldest has to be forgotten", len(recent.hashes))
	}
}
