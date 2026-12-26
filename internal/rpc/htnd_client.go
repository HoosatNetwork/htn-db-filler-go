// Package rpc provides HTND RPC client functionality
package rpc

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/HoosatNetwork/htn-db-filler-go/protowire"
	"github.com/gorilla/websocket"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

var (
	logger *zap.Logger
	once   sync.Once
)

// HTNDClient represents a connection to an HTND node
type HTNDClient struct {
	host          string
	port          string
	baseURL       string
	wsURL         string
	client        *http.Client
	wsConn        *websocket.Conn
	wsMutex       sync.Mutex
	isUtxoIndexed bool
	isSynced      bool
	p2pID         string
	serverVersion string
	useGRPC       bool
	// gRPC fields
	grpcConn    *grpc.ClientConn
	grpcClient  protowire.RPCClient
	grpcStream  protowire.RPC_MessageStreamClient
	streamMutex sync.Mutex
}

// NewHTNDClient creates a new HTND client
func NewHTNDClient(host, port string, useGRPC bool) *HTNDClient {
	once.Do(func() {
		logger, _ = zap.NewProduction()
	})

	baseURL := fmt.Sprintf("http://%s:%s", host, port)
	wsURL := fmt.Sprintf("ws://%s:%s", host, port)

	return &HTNDClient{
		host:    host,
		port:    port,
		baseURL: baseURL,
		wsURL:   wsURL,
		client: &http.Client{
			Timeout: 30 * time.Second,
		},
		useGRPC: useGRPC,
	}
}

// Connect connects to the HTND node and retrieves info
func (c *HTNDClient) Connect(ctx context.Context) error {
	if c.useGRPC {
		return c.connectGRPC(ctx)
	}
	return c.connectHTTP(ctx)
}

// connectHTTP connects using HTTP JSON-RPC
func (c *HTNDClient) connectHTTP(ctx context.Context) error {
	// Get node info
	info, err := c.GetInfo(ctx)
	if err != nil {
		return err
	}

	c.isUtxoIndexed = info.IsUtxoIndexed
	c.isSynced = info.IsSynced
	c.p2pID = info.P2PId
	c.serverVersion = info.ServerVersion

	logger.Info("HTND client connected",
		zap.String("host", c.host),
		zap.String("port", c.port),
		zap.Bool("is_utxo_indexed", c.isUtxoIndexed),
		zap.Bool("is_synced", c.isSynced),
	)

	return nil
}

// connectGRPC connects using gRPC
func (c *HTNDClient) connectGRPC(ctx context.Context) error {
	// Create gRPC connection
	addr := fmt.Sprintf("%s:%s", c.host, c.port)
	conn, err := grpc.DialContext(ctx, addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
		grpc.WithTimeout(30*time.Second),
		// Notice a node that is gone without closing the connection. HTND allows a ping every 30 seconds.
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: time.Minute, Timeout: 20 * time.Second}),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(4*1024*1024*1024),
			grpc.MaxCallSendMsgSize(4*1024*1024*1024),
		),
	)
	if err != nil {
		return fmt.Errorf("failed to connect to gRPC server: %w", err)
	}
	c.grpcConn = conn
	c.grpcClient = protowire.NewRPCClient(conn)

	// Open a bidirectional stream
	stream, err := c.grpcClient.MessageStream(ctx)
	if err != nil {
		conn.Close()
		return fmt.Errorf("failed to open gRPC stream: %w", err)
	}
	c.grpcStream = stream

	// Get node info via gRPC
	info, err := c.getInfoGRPC(ctx)
	if err != nil {
		stream.CloseSend()
		conn.Close()
		return err
	}

	c.isUtxoIndexed = info.IsUtxoIndexed
	c.isSynced = info.IsSynced
	c.p2pID = info.P2PId
	c.serverVersion = info.ServerVersion

	logger.Info("HTND gRPC client connected",
		zap.String("host", c.host),
		zap.String("port", c.port),
		zap.Bool("is_utxo_indexed", c.isUtxoIndexed),
		zap.Bool("is_synced", c.isSynced),
	)

	return nil
}

// IsUtxoIndexed returns whether the node has UTXO index enabled
func (c *HTNDClient) IsUtxoIndexed() bool {
	return c.isUtxoIndexed
}

// IsSynced returns whether the node is synced
func (c *HTNDClient) IsSynced() bool {
	return c.isSynced
}

// NodeInfo represents the response from getInfoRequest
type NodeInfo struct {
	ServerVersion string `json:"serverVersion"`
	IsUtxoIndexed bool   `json:"isUtxoIndexed"`
	IsSynced      bool   `json:"isSynced"`
	P2PId         string `json:"p2pId"`
}

// GetInfo retrieves node information
func (c *HTNDClient) GetInfo(ctx context.Context) (*NodeInfo, error) {
	if c.useGRPC {
		return c.getInfoGRPC(ctx)
	}
	return c.getInfoHTTP(ctx)
}

// getInfoHTTP retrieves node information via HTTP
func (c *HTNDClient) getInfoHTTP(ctx context.Context) (*NodeInfo, error) {
	response, err := c.postRequest(ctx, "getInfoRequest", nil)
	if err != nil {
		return nil, err
	}

	var resp struct {
		GetInfoResponse NodeInfo `json:"getInfoResponse"`
	}

	if err := json.Unmarshal(response, &resp); err != nil {
		return nil, err
	}

	return &resp.GetInfoResponse, nil
}

// getInfoGRPC retrieves node information via gRPC
func (c *HTNDClient) getInfoGRPC(ctx context.Context) (*NodeInfo, error) {
	req := &protowire.GetInfoRequestMessage{}
	reqMsg := &protowire.HoosatdMessage{
		Payload: &protowire.HoosatdMessage_GetInfoRequest{GetInfoRequest: req},
	}

	respMsg, err := c.sendGRPCMessage(ctx, reqMsg)
	if err != nil {
		return nil, err
	}

	resp := respMsg.GetGetInfoResponse()
	if resp == nil {
		return nil, fmt.Errorf("unexpected response type")
	}

	// Check for error in response
	if resp.Error != nil {
		return nil, fmt.Errorf("RPC error: %s", resp.Error.Message)
	}

	return &NodeInfo{
		ServerVersion: resp.ServerVersion,
		IsUtxoIndexed: resp.IsUtxoIndexed,
		IsSynced:      resp.IsSynced,
		P2PId:         resp.P2PId,
	}, nil
}

// BlockDAGInfo represents the response from getBlockDagInfoRequest
type BlockDAGInfo struct {
	VirtualParentHashes []string `json:"virtualParentHashes"`
	TipHashes           []string `json:"tipHashes"`
}

// GetBlockDagInfo retrieves block DAG information
func (c *HTNDClient) GetBlockDagInfo(ctx context.Context) (*BlockDAGInfo, error) {
	if c.useGRPC {
		return c.getBlockDagInfoGRPC(ctx)
	}
	return c.getBlockDagInfoHTTP(ctx)
}

// getBlockDagInfoHTTP retrieves block DAG information via HTTP
func (c *HTNDClient) getBlockDagInfoHTTP(ctx context.Context) (*BlockDAGInfo, error) {
	response, err := c.postRequest(ctx, "getBlockDagInfoRequest", nil)
	if err != nil {
		return nil, err
	}

	var resp struct {
		GetBlockDagInfoResponse BlockDAGInfo `json:"getBlockDagInfoResponse"`
	}

	if err := json.Unmarshal(response, &resp); err != nil {
		return nil, err
	}

	return &resp.GetBlockDagInfoResponse, nil
}

// getBlockDagInfoGRPC retrieves block DAG information via gRPC
func (c *HTNDClient) getBlockDagInfoGRPC(ctx context.Context) (*BlockDAGInfo, error) {
	req := &protowire.GetBlockDagInfoRequestMessage{}
	reqMsg := &protowire.HoosatdMessage{
		Payload: &protowire.HoosatdMessage_GetBlockDagInfoRequest{GetBlockDagInfoRequest: req},
	}

	respMsg, err := c.sendGRPCMessage(ctx, reqMsg)
	if err != nil {
		return nil, err
	}

	resp := respMsg.GetGetBlockDagInfoResponse()
	if resp == nil {
		return nil, fmt.Errorf("unexpected response type")
	}

	// Check for error in response
	if resp.Error != nil {
		return nil, fmt.Errorf("RPC error: %s", resp.Error.Message)
	}

	return &BlockDAGInfo{
		VirtualParentHashes: resp.VirtualParentHashes,
		TipHashes:           resp.TipHashes,
	}, nil
}

// Block represents a block in the HTN blockchain
type Block struct {
	Header struct {
		AcceptedIDMerkleRoot string `json:"acceptedIdMerkleRoot"`
		Bits                 int    `json:"bits"`
		BlueScore            int64  `json:"blueScore"`
		BlueWork             string `json:"blueWork"`
		DAAScore             int64  `json:"daaScore"`
		HashMerkleRoot       string `json:"hashMerkleRoot"`
		Nonce                string `json:"nonce"`
		Parents              []struct {
			ParentHashes []string `json:"parentHashes"`
		} `json:"parents"`
		PruningPoint   string `json:"pruningPoint"`
		Timestamp      int64  `json:"timestamp"`
		UTXOCommitment string `json:"utxoCommitment"`
		Version        int    `json:"version"`
	} `json:"header"`
	Transactions []*Transaction `json:"transactions"`
	VerboseData  struct {
		Difficulty          float64  `json:"difficulty"`
		IsChainBlock        bool     `json:"isChainBlock"`
		IsHeaderOnly        bool     `json:"isHeaderOnly"`
		MergeSetBluesHashes []string `json:"mergeSetBluesHashes"`
		MergeSetRedsHashes  []string `json:"mergeSetRedsHashes"`
		SelectedParentHash  string   `json:"selectedParentHash"`
		ChildrenHashes      []string `json:"childrenHashes"`
	} `json:"verboseData"`
}

// Transaction represents a transaction in the HTN blockchain
type Transaction struct {
	SubnetworkId string `json:"subnetworkId"`
	VerboseData  struct {
		TransactionId string `json:"transactionId"`
		Hash          string `json:"hash"`
		Mass          string `json:"mass"`
		BlockHash     string `json:"blockHash"`
		BlockTime     int64  `json:"blockTime"`
	} `json:"verboseData"`
	Payload string      `json:"payload"`
	Inputs  []*TxInput  `json:"inputs"`
	Outputs []*TxOutput `json:"outputs"`
}

// TxInput represents a transaction input
type TxInput struct {
	PreviousOutpoint struct {
		TransactionId string `json:"transactionId"`
		Index         int    `json:"index"`
	} `json:"previousOutpoint"`
	SignatureScript string `json:"signatureScript"`
	SigOpCount      int    `json:"sigOpCount"`
	VerboseData     struct {
		ScriptPublicKeyAddress string `json:"scriptPublicKeyAddress"`
	} `json:"verboseData"`
}

// TxOutput represents a transaction output
type TxOutput struct {
	Amount          int64 `json:"amount"`
	ScriptPublicKey struct {
		ScriptPublicKey string `json:"scriptPublicKey"`
	} `json:"scriptPublicKey"`
	VerboseData struct {
		ScriptPublicKeyAddress string `json:"scriptPublicKeyAddress"`
		ScriptPublicKeyType    string `json:"scriptPublicKeyType"`
	} `json:"verboseData"`
}

// GetBlock retrieves a block by its hash
func (c *HTNDClient) GetBlock(ctx context.Context, hash string, includeTransactions bool) (*Block, error) {
	if c.useGRPC {
		return c.getBlockGRPC(ctx, hash, includeTransactions)
	}
	return c.getBlockHTTP(ctx, hash, includeTransactions)
}

// getBlockHTTP retrieves a block by its hash via HTTP
func (c *HTNDClient) getBlockHTTP(ctx context.Context, hash string, includeTransactions bool) (*Block, error) {
	params := map[string]interface{}{
		"hash":                hash,
		"includeTransactions": includeTransactions,
	}

	response, err := c.postRequest(ctx, "getBlockRequest", params)
	if err != nil {
		return nil, err
	}

	var resp struct {
		GetBlockResponse struct {
			Block *Block `json:"block"`
		} `json:"getBlockResponse"`
	}

	if err := json.Unmarshal(response, &resp); err != nil {
		return nil, err
	}

	return resp.GetBlockResponse.Block, nil
}

// getBlockGRPC retrieves a block by its hash via gRPC
func (c *HTNDClient) getBlockGRPC(ctx context.Context, hash string, includeTransactions bool) (*Block, error) {
	req := &protowire.GetBlockRequestMessage{
		Hash:                hash,
		IncludeTransactions: includeTransactions,
	}
	reqMsg := &protowire.HoosatdMessage{
		Payload: &protowire.HoosatdMessage_GetBlockRequest{GetBlockRequest: req},
	}

	respMsg, err := c.sendGRPCMessage(ctx, reqMsg)
	if err != nil {
		return nil, err
	}

	resp := respMsg.GetGetBlockResponse()
	if resp == nil || resp.Block == nil {
		return nil, fmt.Errorf("block not found")
	}

	// Check for error in response
	if resp.Error != nil {
		return nil, fmt.Errorf("RPC error: %s", resp.Error.Message)
	}

	return protoBlockToBlock(resp.Block), nil
}

// GetBlocksRequest represents the request for getBlocksRequest
type GetBlocksRequest struct {
	LowHash             string `json:"lowHash"`
	IncludeTransactions bool   `json:"includeTransactions"`
	IncludeBlocks       bool   `json:"includeBlocks"`
}

// GetBlocksResponse represents the response from getBlocksRequest
type GetBlocksResponse struct {
	BlockHashes []string `json:"blockHashes"`
	Blocks      []*Block `json:"blocks"`
}

// GetBlocks retrieves multiple blocks starting from lowHash
func (c *HTNDClient) GetBlocks(ctx context.Context, lowHash string, includeTransactions bool) (*GetBlocksResponse, error) {
	if c.useGRPC {
		return c.getBlocksGRPC(ctx, lowHash, includeTransactions)
	}
	return c.getBlocksHTTP(ctx, lowHash, includeTransactions)
}

// getBlocksHTTP retrieves multiple blocks via HTTP
func (c *HTNDClient) getBlocksHTTP(ctx context.Context, lowHash string, includeTransactions bool) (*GetBlocksResponse, error) {
	params := GetBlocksRequest{
		LowHash:             lowHash,
		IncludeTransactions: includeTransactions,
		IncludeBlocks:       true,
	}

	response, err := c.postRequest(ctx, "getBlocksRequest", params)
	if err != nil {
		return nil, err
	}

	var resp struct {
		GetBlocksResponse GetBlocksResponse `json:"getBlocksResponse"`
	}

	if err := json.Unmarshal(response, &resp); err != nil {
		return nil, err
	}

	return &resp.GetBlocksResponse, nil
}

// getBlocksGRPC retrieves multiple blocks via gRPC
func (c *HTNDClient) getBlocksGRPC(ctx context.Context, lowHash string, includeTransactions bool) (*GetBlocksResponse, error) {
	req := &protowire.GetBlocksRequestMessage{
		LowHash:             lowHash,
		IncludeBlocks:       true,
		IncludeTransactions: includeTransactions,
	}
	reqMsg := &protowire.HoosatdMessage{
		Payload: &protowire.HoosatdMessage_GetBlocksRequest{GetBlocksRequest: req},
	}

	respMsg, err := c.sendGRPCMessage(ctx, reqMsg)
	if err != nil {
		return nil, err
	}

	resp := respMsg.GetGetBlocksResponse()
	if resp == nil {
		return nil, fmt.Errorf("unexpected response type")
	}

	// Check for error in response
	if resp.Error != nil {
		return nil, fmt.Errorf("RPC error: %s", resp.Error.Message)
	}

	blocks := make([]*Block, len(resp.Blocks))
	for i, protoBlock := range resp.Blocks {
		blocks[i] = protoBlockToBlock(protoBlock)
	}

	return &GetBlocksResponse{
		BlockHashes: resp.BlockHashes,
		Blocks:      blocks,
	}, nil
}

// VirtualSelectedParentChainRequest represents the request for getVirtualSelectedParentChainFromBlockRequest
type VirtualSelectedParentChainRequest struct {
	StartHash                     string `json:"startHash"`
	IncludeAcceptedTransactionIds bool   `json:"includeAcceptedTransactionIds"`
}

// VirtualSelectedParentChainResponse represents the response from getVirtualSelectedParentChainFromBlockRequest
type VirtualSelectedParentChainResponse struct {
	AcceptedTransactionIds  []*AcceptedTxDict `json:"acceptedTransactionIds"`
	AddedChainBlockHashes   []string          `json:"addedChainBlockHashes"`
	RemovedChainBlockHashes []string          `json:"removedChainBlockHashes"`
	Error                   *Error            `json:"error"`
}

// AcceptedTxDict represents an accepted transaction dictionary
type AcceptedTxDict struct {
	AcceptingBlockHash     string   `json:"acceptingBlockHash"`
	AcceptedTransactionIds []string `json:"acceptedTransactionIds"`
}

// Error represents an error response
type Error struct {
	Message string `json:"message"`
	Code    int    `json:"code"`
}

// GetVirtualSelectedParentChain retrieves the virtual selected parent chain from a block
func (c *HTNDClient) GetVirtualSelectedParentChain(ctx context.Context, startHash string) (*VirtualSelectedParentChainResponse, error) {
	if c.useGRPC {
		return c.getVirtualSelectedParentChainGRPC(ctx, startHash)
	}
	return c.getVirtualSelectedParentChainHTTP(ctx, startHash)
}

// getVirtualSelectedParentChainHTTP retrieves virtual chain via HTTP
func (c *HTNDClient) getVirtualSelectedParentChainHTTP(ctx context.Context, startHash string) (*VirtualSelectedParentChainResponse, error) {
	params := VirtualSelectedParentChainRequest{
		StartHash:                     startHash,
		IncludeAcceptedTransactionIds: true,
	}

	response, err := c.postRequest(ctx, "getVirtualSelectedParentChainFromBlockRequest", params)
	if err != nil {
		return nil, err
	}

	var resp struct {
		GetVirtualSelectedParentChainFromBlockResponse VirtualSelectedParentChainResponse `json:"getVirtualSelectedParentChainFromBlockResponse"`
	}

	if err := json.Unmarshal(response, &resp); err != nil {
		return nil, err
	}

	return &resp.GetVirtualSelectedParentChainFromBlockResponse, nil
}

// getVirtualSelectedParentChainGRPC retrieves virtual chain via gRPC
func (c *HTNDClient) getVirtualSelectedParentChainGRPC(ctx context.Context, startHash string) (*VirtualSelectedParentChainResponse, error) {
	req := &protowire.GetVirtualSelectedParentChainFromBlockRequestMessage{
		StartHash:                     startHash,
		IncludeAcceptedTransactionIds: true,
	}
	reqMsg := &protowire.HoosatdMessage{
		Payload: &protowire.HoosatdMessage_GetVirtualSelectedParentChainFromBlockRequest{GetVirtualSelectedParentChainFromBlockRequest: req},
	}

	respMsg, err := c.sendGRPCMessage(ctx, reqMsg)
	if err != nil {
		return nil, err
	}

	resp := respMsg.GetGetVirtualSelectedParentChainFromBlockResponse()
	if resp == nil {
		return nil, fmt.Errorf("unexpected response type")
	}

	// Check for error in response
	if resp.Error != nil {
		return nil, fmt.Errorf("RPC error: %s", resp.Error.Message)
	}

	acceptedTxIds := make([]*AcceptedTxDict, len(resp.AcceptedTransactionIds))
	for i, entry := range resp.AcceptedTransactionIds {
		acceptedTxIds[i] = &AcceptedTxDict{
			AcceptingBlockHash:     entry.AcceptingBlockHash,
			AcceptedTransactionIds: entry.AcceptedTransactionIds,
		}
	}

	return &VirtualSelectedParentChainResponse{
		AcceptedTransactionIds:  acceptedTxIds,
		AddedChainBlockHashes:   resp.AddedChainBlockHashes,
		RemovedChainBlockHashes: resp.RemovedChainBlockHashes,
	}, nil
}

// BalanceRequest represents the request for getBalanceByAddressRequest
type BalanceRequest struct {
	Address string `json:"address"`
}

// BalanceResponse represents the response from getBalanceByAddressRequest
type BalanceResponse struct {
	Balance int64  `json:"balance"`
	Error   *Error `json:"error"`
}

// GetBalance retrieves the balance for an address
func (c *HTNDClient) GetBalance(ctx context.Context, address string) (*BalanceResponse, error) {
	if c.useGRPC {
		return c.getBalanceGRPC(ctx, address)
	}
	return c.getBalanceHTTP(ctx, address)
}

// getBalanceHTTP retrieves balance via HTTP
func (c *HTNDClient) getBalanceHTTP(ctx context.Context, address string) (*BalanceResponse, error) {
	params := BalanceRequest{
		Address: address,
	}

	response, err := c.postRequest(ctx, "getBalanceByAddressRequest", params)
	if err != nil {
		return nil, err
	}

	var resp struct {
		GetBalanceByAddressResponse BalanceResponse `json:"getBalanceByAddressResponse"`
	}

	if err := json.Unmarshal(response, &resp); err != nil {
		return nil, err
	}

	return &resp.GetBalanceByAddressResponse, nil
}

// getBalanceGRPC retrieves balance via gRPC
func (c *HTNDClient) getBalanceGRPC(ctx context.Context, address string) (*BalanceResponse, error) {
	req := &protowire.GetBalanceByAddressRequestMessage{Address: address}
	reqMsg := &protowire.HoosatdMessage{
		Payload: &protowire.HoosatdMessage_GetBalanceByAddressRequest{GetBalanceByAddressRequest: req},
	}

	respMsg, err := c.sendGRPCMessage(ctx, reqMsg)
	if err != nil {
		return nil, err
	}

	resp := respMsg.GetGetBalanceByAddressResponse()
	if resp == nil {
		return nil, fmt.Errorf("unexpected response type")
	}

	// Check for error in response
	if resp.Error != nil {
		return nil, fmt.Errorf("RPC error: %s", resp.Error.Message)
	}

	return &BalanceResponse{
		Balance: int64(resp.Balance),
	}, nil
}

// postRequest sends a POST request to the HTND node
func (c *HTNDClient) postRequest(ctx context.Context, command string, params interface{}) ([]byte, error) {
	url := fmt.Sprintf("%s/rpc", c.baseURL)

	// Create request payload
	request := map[string]interface{}{
		"jsonrpc": "2.0",
		"method":  command,
		"params":  params,
		"id":      1,
	}

	jsonData, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, "POST", url, strings.NewReader(string(jsonData)))
	if err != nil {
		return nil, err
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("unexpected status code: %d, body: %s", resp.StatusCode, string(body))
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	// Parse response
	var result map[string]interface{}
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, err
	}

	// Check for error in response
	if errObj, ok := result["error"]; ok && errObj != nil {
		return nil, fmt.Errorf("RPC error: %v", errObj)
	}

	// Return the result
	if resultData, ok := result[command[0:len(command)-7]+"Response"]; ok {
		return json.Marshal(resultData)
	}

	return body, nil
}

// sendGRPCMessage sends a gRPC message and receives a response
// Note: Error checking must be done by the caller on the specific response type
func (c *HTNDClient) sendGRPCMessage(ctx context.Context, reqMsg *protowire.HoosatdMessage) (*protowire.HoosatdMessage, error) {
	c.streamMutex.Lock()
	defer c.streamMutex.Unlock()

	// A failed stream stays failed, for example after the node was restarted. The connection below it is
	// re-established on its own, so a new stream is enough.
	if c.grpcStream == nil {
		stream, err := c.grpcClient.MessageStream(context.Background())
		if err != nil {
			return nil, fmt.Errorf("failed to open gRPC stream: %w", err)
		}
		c.grpcStream = stream
		logger.Info("Opened a new gRPC stream", zap.String("host", c.host), zap.String("port", c.port))
	}

	// Send request
	if err := c.grpcStream.Send(reqMsg); err != nil {
		if err == io.EOF {
			// The stream was closed. Recv returns the reason and releases the stream.
			_, err = c.grpcStream.Recv()
		}
		c.grpcStream = nil
		return nil, fmt.Errorf("failed to send gRPC message: %w", err)
	}

	// Receive response
	respMsg, err := c.grpcStream.Recv()
	if err != nil {
		c.grpcStream = nil
		if err == io.EOF {
			return nil, fmt.Errorf("connection closed by server")
		}
		return nil, fmt.Errorf("failed to receive gRPC message: %w", err)
	}

	return respMsg, nil
}

// ConnectWebSocket connects to the HTND node via WebSocket
func (c *HTNDClient) ConnectWebSocket(ctx context.Context) error {
	c.wsMutex.Lock()
	defer c.wsMutex.Unlock()

	var err error
	c.wsConn, _, err = websocket.DefaultDialer.DialContext(ctx, c.wsURL, nil)
	if err != nil {
		return err
	}

	return nil
}

// CloseWebSocket closes the WebSocket connection
func (c *HTNDClient) CloseWebSocket() error {
	c.wsMutex.Lock()
	defer c.wsMutex.Unlock()

	if c.wsConn != nil {
		return c.wsConn.Close()
	}
	return nil
}

// Subscribe subscribes to notifications
func (c *HTNDClient) Subscribe(ctx context.Context, command string, params interface{}, callback func([]byte)) error {
	if err := c.ConnectWebSocket(ctx); err != nil {
		return err
	}

	go func() {
		defer c.CloseWebSocket()

		// Create subscription request
		request := map[string]interface{}{
			"jsonrpc": "2.0",
			"method":  command,
			"params":  params,
			"id":      1,
		}

		jsonData, _ := json.Marshal(request)

		// Send subscription request
		if err := c.wsConn.WriteMessage(websocket.TextMessage, jsonData); err != nil {
			logger.Error("Failed to send subscription request", zap.Error(err))
			return
		}

		// Read messages
		for {
			select {
			case <-ctx.Done():
				return
			default:
				_, message, err := c.wsConn.ReadMessage()
				if err != nil {
					logger.Error("Failed to read WebSocket message", zap.Error(err))
					return
				}
				callback(message)
			}
		}
	}()

	return nil
}

// HTNDMultiClient manages multiple HTND client connections
type HTNDMultiClient struct {
	clients []*HTNDClient
	current int
	mutex   sync.Mutex
}

// NewHTNDMultiClient creates a new multi-client
func NewHTNDMultiClient(hosts []string, useGRPC bool) *HTNDMultiClient {
	clients := make([]*HTNDClient, 0, len(hosts))
	for _, host := range hosts {
		parts := strings.Split(host, ":")
		if len(parts) < 2 {
			continue
		}
		client := NewHTNDClient(parts[0], parts[1], useGRPC)
		clients = append(clients, client)
	}

	return &HTNDMultiClient{
		clients: clients,
	}
}

// InitializeAll initializes all client connections
func (m *HTNDMultiClient) InitializeAll(ctx context.Context) error {
	connectedCount := 0
	utxoIndexedCount := 0
	syncedCount := 0

	for _, client := range m.clients {
		if err := client.Connect(ctx); err != nil {
			logger.Warn("Failed to connect to HTND client",
				zap.String("host", client.host),
				zap.String("port", client.port),
				zap.Error(err))
			continue
		}
		connectedCount++
		if client.IsUtxoIndexed() {
			utxoIndexedCount++
		}
		if client.IsSynced() {
			syncedCount++
		}
	}

	logger.Info("HTND clients summary",
		zap.Int("connected", connectedCount),
		zap.Int("utxo_indexed", utxoIndexedCount),
		zap.Int("synced", syncedCount))

	// Check if we have at least one connected client
	if m.GetUTXOIndexedClient() == nil {
		return fmt.Errorf("no UTXO indexed clients available")
	}

	return nil
}

// GetUTXOIndexedClient returns a client that has UTXO index enabled
func (m *HTNDMultiClient) GetUTXOIndexedClient() *HTNDClient {
	for _, client := range m.clients {
		if client.IsUtxoIndexed() {
			return client
		}
	}
	return nil
}

// GetSyncedClient returns a client that is synced
func (m *HTNDMultiClient) GetSyncedClient() *HTNDClient {
	for _, client := range m.clients {
		if client.IsSynced() {
			return client
		}
	}
	return nil
}

// Request sends a request using the multi-client
func (m *HTNDMultiClient) Request(ctx context.Context, command string, params interface{}) ([]byte, error) {
	client := m.GetUTXOIndexedClient()
	if client == nil {
		return nil, fmt.Errorf("no UTXO indexed clients available")
	}

	return client.postRequest(ctx, command, params)
}

// GetBlock retrieves a block using the multi-client
func (m *HTNDMultiClient) GetBlock(ctx context.Context, hash string, includeTransactions bool) (*Block, error) {
	client := m.GetUTXOIndexedClient()
	if client == nil {
		return nil, fmt.Errorf("no UTXO indexed clients available")
	}

	return client.GetBlock(ctx, hash, includeTransactions)
}

// GetBlocks retrieves multiple blocks using the multi-client
func (m *HTNDMultiClient) GetBlocks(ctx context.Context, lowHash string, includeTransactions bool) (*GetBlocksResponse, error) {
	client := m.GetUTXOIndexedClient()
	if client == nil {
		return nil, fmt.Errorf("no UTXO indexed clients available")
	}

	return client.GetBlocks(ctx, lowHash, includeTransactions)
}

// GetBlockDagInfo retrieves block DAG information using the multi-client
func (m *HTNDMultiClient) GetBlockDagInfo(ctx context.Context) (*BlockDAGInfo, error) {
	client := m.GetUTXOIndexedClient()
	if client == nil {
		return nil, fmt.Errorf("no UTXO indexed clients available")
	}

	return client.GetBlockDagInfo(ctx)
}

// GetVirtualSelectedParentChain retrieves virtual chain information
func (m *HTNDMultiClient) GetVirtualSelectedParentChain(ctx context.Context, startHash string) (*VirtualSelectedParentChainResponse, error) {
	client := m.GetUTXOIndexedClient()
	if client == nil {
		return nil, fmt.Errorf("no UTXO indexed clients available")
	}

	return client.GetVirtualSelectedParentChain(ctx, startHash)
}

// GetBalance retrieves balance for an address
func (m *HTNDMultiClient) GetBalance(ctx context.Context, address string) (*BalanceResponse, error) {
	client := m.GetUTXOIndexedClient()
	if client == nil {
		return nil, fmt.Errorf("no UTXO indexed clients available")
	}

	return client.GetBalance(ctx, address)
}

// WaitForSync waits for at least one client to be synced
// If already synced, returns immediately
func (m *HTNDMultiClient) WaitForSync(ctx context.Context, checkInterval time.Duration) error {
	// Check immediately first
	if m.GetSyncedClient() != nil {
		return nil
	}

	// Create a timeout context - wait max 30 minutes for sync
	timeoutCtx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()

	for {
		select {
		case <-timeoutCtx.Done():
			return fmt.Errorf("timeout waiting for HTND node to sync")
		case <-time.After(checkInterval):
			// Log status of all clients
			for i, client := range m.clients {
				status := "not synced"
				if client.IsSynced() {
					status = "SYNCED"
				} else if client.IsUtxoIndexed() {
					status = "UTXO indexed, not synced"
				} else {
					status = "not UTXO indexed, not synced"
				}
				logger.Info("HTND node status",
					zap.Int("index", i),
					zap.String("host", client.host),
					zap.String("status", status))
			}

			if m.GetSyncedClient() != nil {
				return nil
			}
			logger.Info("Waiting for HTND node to sync...")
		}
	}
}

// protoBlockToBlock converts protobuf RpcBlock to our Block type
func protoBlockToBlock(protoBlock *protowire.RpcBlock) *Block {
	// Convert parents
	var parents []struct {
		ParentHashes []string `json:"parentHashes"`
	}
	for _, p := range protoBlock.Header.Parents {
		parents = append(parents, struct {
			ParentHashes []string `json:"parentHashes"`
		}{ParentHashes: p.ParentHashes})
	}

	// Convert transactions
	var txs []*Transaction
	for _, protoTx := range protoBlock.Transactions {
		txs = append(txs, protoTxToTransaction(protoTx))
	}

	return &Block{
		Header: struct {
			AcceptedIDMerkleRoot string `json:"acceptedIdMerkleRoot"`
			Bits                 int    `json:"bits"`
			BlueScore            int64  `json:"blueScore"`
			BlueWork             string `json:"blueWork"`
			DAAScore             int64  `json:"daaScore"`
			HashMerkleRoot       string `json:"hashMerkleRoot"`
			Nonce                string `json:"nonce"`
			Parents              []struct {
				ParentHashes []string `json:"parentHashes"`
			} `json:"parents"`
			PruningPoint   string `json:"pruningPoint"`
			Timestamp      int64  `json:"timestamp"`
			UTXOCommitment string `json:"utxoCommitment"`
			Version        int    `json:"version"`
		}{
			AcceptedIDMerkleRoot: protoBlock.Header.AcceptedIdMerkleRoot,
			Bits:                 int(protoBlock.Header.Bits),
			BlueScore:            int64(protoBlock.Header.BlueScore),
			BlueWork:             protoBlock.Header.BlueWork,
			DAAScore:             int64(protoBlock.Header.DaaScore),
			HashMerkleRoot:       protoBlock.Header.HashMerkleRoot,
			Nonce:                fmt.Sprintf("%d", protoBlock.Header.Nonce),
			Parents:              parents,
			PruningPoint:         protoBlock.Header.PruningPoint,
			Timestamp:            int64(protoBlock.Header.Timestamp),
			UTXOCommitment:       protoBlock.Header.UtxoCommitment,
			Version:              int(protoBlock.Header.Version),
		},
		Transactions: txs,
		VerboseData: struct {
			Difficulty          float64  `json:"difficulty"`
			IsChainBlock        bool     `json:"isChainBlock"`
			IsHeaderOnly        bool     `json:"isHeaderOnly"`
			MergeSetBluesHashes []string `json:"mergeSetBluesHashes"`
			MergeSetRedsHashes  []string `json:"mergeSetRedsHashes"`
			SelectedParentHash  string   `json:"selectedParentHash"`
			ChildrenHashes      []string `json:"childrenHashes"`
		}{
			Difficulty:          protoBlock.VerboseData.Difficulty,
			IsChainBlock:        protoBlock.VerboseData.IsChainBlock,
			IsHeaderOnly:        protoBlock.VerboseData.IsHeaderOnly,
			MergeSetBluesHashes: protoBlock.VerboseData.MergeSetBluesHashes,
			MergeSetRedsHashes:  protoBlock.VerboseData.MergeSetRedsHashes,
			SelectedParentHash:  protoBlock.VerboseData.SelectedParentHash,
			ChildrenHashes:      protoBlock.VerboseData.ChildrenHashes,
		},
	}
}

// protoTxToTransaction converts protobuf RpcTransaction to our Transaction type
func protoTxToTransaction(protoTx *protowire.RpcTransaction) *Transaction {
	// Convert inputs
	var inputs []*TxInput
	for _, protoInput := range protoTx.Inputs {
		inputs = append(inputs, &TxInput{
			PreviousOutpoint: struct {
				TransactionId string `json:"transactionId"`
				Index         int    `json:"index"`
			}{
				TransactionId: protoInput.PreviousOutpoint.TransactionId,
				Index:         int(protoInput.PreviousOutpoint.Index),
			},
			SignatureScript: protoInput.SignatureScript,
			SigOpCount:      int(protoInput.SigOpCount),
			VerboseData: struct {
				ScriptPublicKeyAddress string `json:"scriptPublicKeyAddress"`
			}{},
		})
	}

	// Convert outputs
	var outputs []*TxOutput
	for _, protoOutput := range protoTx.Outputs {
		address := ""
		if protoOutput.VerboseData != nil {
			address = protoOutput.VerboseData.ScriptPublicKeyAddress
		}

		outputs = append(outputs, &TxOutput{
			Amount: int64(protoOutput.Amount),
			ScriptPublicKey: struct {
				ScriptPublicKey string `json:"scriptPublicKey"`
			}{},
			VerboseData: struct {
				ScriptPublicKeyAddress string `json:"scriptPublicKeyAddress"`
				ScriptPublicKeyType    string `json:"scriptPublicKeyType"`
			}{
				ScriptPublicKeyAddress: address,
				ScriptPublicKeyType:    protoOutput.VerboseData.ScriptPublicKeyType,
			},
		})
	}

	return &Transaction{
		SubnetworkId: protoTx.SubnetworkId,
		VerboseData: struct {
			TransactionId string `json:"transactionId"`
			Hash          string `json:"hash"`
			Mass          string `json:"mass"`
			BlockHash     string `json:"blockHash"`
			BlockTime     int64  `json:"blockTime"`
		}{
			TransactionId: protoTx.VerboseData.TransactionId,
			Hash:          protoTx.VerboseData.Hash,
			Mass:          fmt.Sprintf("%d", protoTx.VerboseData.Mass),
			BlockHash:     protoTx.VerboseData.BlockHash,
			BlockTime:     int64(protoTx.VerboseData.BlockTime),
		},
		Payload: protoTx.Payload,
		Inputs:  inputs,
		Outputs: outputs,
	}
}
