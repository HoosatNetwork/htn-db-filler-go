# HTN Database Filler - Go Version

A high-performance Go implementation of the Hoosat Network (HTN) Database Filler, designed to efficiently transfer blockchain data from HTND nodes to PostgreSQL.

## Features

- **Native Concurrency**: Leverages Go's goroutines and channels for true parallelism (no GIL limitations)
- **High Performance**: Optimized for processing large clusters of blocks and transactions
- **Resilient Architecture**: Automatic restarts, exponential backoff, and graceful error handling
- **Multi-Node Support**: Connects to multiple HTND instances via RPC
- **Batch Processing**: Efficient batch commits to PostgreSQL
- **Balance Processing**: Background balance updates with configurable retry logic
- **Virtual Chain Support**: Handles virtual chain and accepted transaction updates
- **Docker Ready**: Includes Dockerfile for easy deployment

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│                    HTN Database Filler (Go)                 │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐          │
│  │   Config    │  │   Logger    │  │  Database   │          │
│  └─────────────┘  └─────────────┘  └─────────────┘          │
│        │              │                │                    │
│        ▼              ▼                ▼                    │
│  ┌─────────────────────────────────────────────────────────┐│
│  │                    RPC Layer (HTND)                     ││
│  │  ┌─────────────┐  ┌─────────────────────────────────┐   ││
│  │  │HTNDClient   │  │   HTNDMultiClientLoad Balancing │   ││
│  │  └─────────────┘  └─────────────────────────────────┘   ││
│  └─────────────────────────────────────────────────────────┘│
│        │                                                │   |
│        ▼                                                ▼   |
│  ┌─────────────────┐    ┌────────────────────────────────┐  │
│  │   Main Loop     │    │        Processors              │  │
│  │                 │    │  ┌─────────────────────────┐   │  │
│  │ - Startup       │    │  │   BlocksProcessor       │   │  │
│  │ - Shutdown      │    │  │   - Block Fetching      │   │  │
│  │ - Signal Handl. │    │  │   - Transactions        │   │  │
│  │                 │    │  │   - Batch Commit        │   │  │
│  └─────────────────┘    │  └─────────────────────────┘   │  │
│                         │  ┌─────────────────────────┐   │  │
│                         │  │   VirtualChainProcessor │   │  │
│                         │  │   - Virtual Chain       │   │  │
│                         │  │   - Accepted TX Status  │   │  │
│                         │  └─────────────────────────┘   │  │
│                         │  ┌─────────────────────────┐   │  │
│                         │  │   BalanceProcessor      │   │  │
│                         │  │   - Address Balance     │   │  │
│                         │  │   - Retry Logic         │   │  │
│                         │  │   - Batch Processing    │   │  │
│                         │  └─────────────────────────┘   │  │
│                         └────────────────────────────────┘  │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

## Quick Start

### Prerequisites

- Go 1.21+ installed
- PostgreSQL 12+ 
- HTND node(s) running with RPC enabled

### Installation

1. Clone the repository:
```bash
git clone https://github.com/HoosatNetwork/htn-db-filler-go.git
cd htn-db-filler-go
```

2. Install dependencies:
```bash
go mod download
```

3. Build the application:
```bash
go build -o htn-db-filler main.go
```

### Configuration

Set environment variables before running:

```bash
# Required
HTND_HOSTS_1=your-htnd-node-host:42420
export SQL_URI=postgresql://user:password@localhost:5432/htndb?sslmode=disable

# Optional
export START_HASH="0000000000000000000000000000000000000000000000000000000000000000"
export BATCH_PROCESSING=true
export BALANCE_ENABLED=true
export UPDATE_BALANCE_ON_BOOT=true
export BLOCK_COMMIT_BATCH=100
export CLUSTER_SIZE=5
export CATCH_UP_CLUSTER_SIZE=500
export CLUSTER_WAIT_SECONDS=1
export MAX_TIME_DRIFT_SECONDS=1800

# Balance configuration
export BALANCE_BATCH_SIZE=25
export BALANCE_PAUSE_SECONDS=0.05
export BALANCE_RPC_TIMEOUT_SECONDS=180
export BALANCE_RETRY_MAX_ATTEMPTS=5
export BALANCE_RETRY_BASE_DELAY_SECONDS=1
export BALANCE_RETRY_MAX_DELAY_SECONDS=60
export BALANCE_THREADED=true

# Debug/Logging
export DEBUG=true
export PROFILE=false
```

### Running

```bash
./htn-db-filler
```

### Docker

Build and run with Docker:

```bash
# Build
docker build -t htn-db-filler-go .

# Run
docker run -d \
  --name htn-db-filler \
  -e HTND_HOSTS_1=your-htnd-host:42420 \
  -e SQL_URI=postgresql://user:password@postgres:5432/htndb?sslmode=disable \
  htn-db-filler-go
```

## Environment Variables

### Database Configuration
- `SQL_URI`: PostgreSQL connection string (required)

### HTND Configuration
- `HTND_HOSTS_1` to `HTND_HOSTS_100`: HTND node host:port pairs

### Processing Configuration
- `START_HASH`: Starting block hash (optional)
- `FIND_START_BLOCK`: Find start block from database (true/false, default: false)
- `BATCH_PROCESSING`: Enable batch transaction processing (true/false, default: false)
- `BLOCK_COMMIT_BATCH`: Number of blocks per database batch (default: 100)
- `CLUSTER_SIZE`: Number of blocks to fetch per cluster (default: 5)
- `CATCH_UP_CLUSTER_SIZE`: Cluster size during catch-up (default: 500)
- `CLUSTER_WAIT_SECONDS`: Wait time between clusters when synced (default: 1)
- `MAX_TIME_DRIFT_SECONDS`: Maximum allowed time drift for blocks (default: 1800)

### Balance Configuration
- `BALANCE_ENABLED`: Enable balance processing (true/false, default: false)
- `UPDATE_BALANCE_ON_BOOT`: Update all balances on startup (true/false, default: false)
- `UPDATE_BALANCE_ONLY`: Run only balance updates, no block processing (true/false, default: false)
- `BALANCE_ONLY_REFRESH_SECONDS`: Refresh interval for UPDATE_BALANCE_ONLY mode (default: 1800)
- `BALANCE_BATCH_SIZE`: Number of addresses per balance batch (default: 25)
- `BALANCE_PAUSE_SECONDS`: Pause between balance updates (default: 0.05)
- `BALANCE_RPC_TIMEOUT_SECONDS`: RPC timeout for balance queries (default: 180)
- `BALANCE_RETRY_MAX_ATTEMPTS`: Max retry attempts for failed balance queries (default: 5)
- `BALANCE_RETRY_BASE_DELAY_SECONDS`: Base delay for exponential backoff (default: 1)
- `BALANCE_RETRY_MAX_DELAY_SECONDS`: Maximum delay for exponential backoff (default: 60)
- `BALANCE_THREADED`: Use background threads for balance updates (true/false, default: true)

### Other Configuration
- `DEBUG`: Enable debug logging (true/false, default: false)
- `PROFILE`: Enable profiling (true/false, default: false)
- `START_TX_ADDR_MAPPING_UPDATER`: Enable legacy transaction-address mapping updater (true/false, default: false)

## Database Schema

The application automatically creates the following tables:

- `blocks`: Block information (hash, parents, timestamps, scores, etc.)
- `transactions`: Transaction information (ID, hash, mass, block references, acceptance status)
- `transactions_outputs`: Transaction outputs (amount, script public key, addresses)
- `transactions_inputs`: Transaction inputs (previous outpoint references, signature scripts)
- `balances`: Address balances
- `tx_id_address_mapping`: Transaction-address mapping for efficient queries
- `vars`: Key-value storage for application state

## Performance Tuning

### For High Throughput
```bash
# Increase batch sizes
BLOCK_COMMIT_BATCH=500
CLUSTER_SIZE=10
CATCH_UP_CLUSTER_SIZE=1000

# Enable batch processing
BATCH_PROCESSING=true
TX_BATCH_SIZE=200
```

### For Low Memory Usage
```bash
# Smaller batches
BLOCK_COMMIT_BATCH=50
CLUSTER_SIZE=2
CATCH_UP_CLUSTER_SIZE=100
TX_BATCH_SIZE=50
```

### For Many Nodes
```bash
# Multiple HTND hosts for load balancing
HTND_HOSTS_1=node1:42420
HTND_HOSTS_2=node2:42420
HTND_HOSTS_3=node3:42420
```

## Concurrency Model

The Go version leverages native concurrency primitives:

1. **Goroutines**: Independent execution units for different processing stages
2. **Channels**: Communication between goroutines (block fetching, processing, committing)
3. **Worker Pools**: Fixed number of workers for database operations
4. **Mutexes**: Synchronization for shared data structures
5. **Context**: Graceful shutdown and cancellation

### Key Concurrent Components

- **Block Fetcher**: Multiple workers fetch blocks from HTND nodes
- **Block Processor**: Processes and validates blocks
- **Transaction Processor**: Extracts and processes transactions, inputs, and outputs
- **Database Committer**: Batch inserts to PostgreSQL with configurable batch sizes
- **Balance Worker**: Background worker for balance updates with retry logic

## Error Handling

- **Automatic Retries**: Exponential backoff for transient errors
- **Deadlock Detection**: Retries with backoff for database deadlocks
- **Connection Resilience**: Reconnects to HTND nodes on failure
- **Memory Safety**: Proper cleanup and context cancellation

## Monitoring

The application provides structured logging using Zap. Key metrics to monitor:

- Block processing rate
- Transaction processing rate
- Database commit times
- Balance update throughput
- Error rates and types

## Troubleshooting

### Common Issues

1. **Database connection errors**
   - Verify PostgreSQL is running and accessible
   - Check connection string format
   - Ensure proper network connectivity

2. **HTND connection errors**
   - Verify HTND node is running and RPC is enabled
   - Check host and port configuration
   - Ensure node is synced

3. **Memory issues**
   - Reduce batch sizes
   - Increase cluster wait time
   - Monitor memory usage

4. **Slow processing**
   - Increase concurrency (worker counts)
   - Optimize database indexes
   - Check for bottlenecks in PostgreSQL

### Debug Mode

Enable debug logging for detailed information:
```bash
DEBUG=true ./htn-db-filler
```

## Comparison with Python Version

| Feature | Python Version | Go Version |
|---------|---------------|-----------|
| Concurrency | asyncio (GIL limited) | Native goroutines (true parallelism) |
| Performance | Good | Better (2-10x faster) |
| Memory Usage | Higher | Lower |
| Error Handling | Async retries | Structured retries with backoff |
| Batch Processing | Available | Available, more efficient |
| Database Connectivity | SQLAlchemy | sqlx (lighter, faster) |
| RPC Client | gRPC with threads | HTTP/JSON RPC |
| Startup Time | Slower | Faster |
| Deployment | Docker | Docker |

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Run tests: `go test ./...`
5. Submit a pull request

## License

MIT License - see LICENSE file for details.

## Acknowledgments

- Original Python version: [HoosatNetwork/htn-db-filler](https://github.com/HoosatNetwork/htn-db-filler)
- Kaspa project: [kaspanet/kaspad](https://github.com/kaspanet/kaspad)
- Go community: [golang.org](https://golang.org)
