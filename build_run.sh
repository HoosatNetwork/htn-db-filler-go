#!/bin/bash

# HTN Database Filler Go - Build and Run Script

set -e

# Configuration
CONTAINER_NAME="htn-db-filler-go"
IMAGE_NAME="htn-db-filler-go"
TAG="latest"
BINARY_NAME="htn-db-filler"

# Function to build the application
build() {
    echo "Building HTN Database Filler Go..."
    
    # Download dependencies
    go mod download
    
    # Build for local platform
    echo "Building binary..."
    go build -o ${BINARY_NAME} main.go
    
    echo "Build completed successfully!"
}

# Function to build Docker image
build_docker() {
    echo "Building Docker image: ${IMAGE_NAME}:${TAG}"
    docker build -t "${IMAGE_NAME}:${TAG}" .
    echo "Docker image built successfully!"
}

# Function to run locally
run() {
    echo "Starting HTN Database Filler..."
    
    # Check if binary exists
    if [ ! -f "${BINARY_NAME}" ]; then
        echo "Binary not found. Building..."
        build
    fi
    
    # Run with environment variables
    exec ./${BINARY_NAME}
}

# Function to run in Docker
run_docker() {
    echo "Running Docker container: ${CONTAINER_NAME}"
    
    # Check if container already exists
    if docker ps -aq -f "name=${CONTAINER_NAME}" | grep -q .; then
        echo "Existing container found. Stopping and removing..."
        docker stop "${CONTAINER_NAME}" || true
        docker rm "${CONTAINER_NAME}" || true
    fi
    
    # Run container
    docker run -d \
        --name "${CONTAINER_NAME}" \
        --network host \
        --restart unless-stopped \
        -e HTND_HOSTS_1=${HTND_HOSTS_1:-127.0.0.1:42420} \
        -e SQL_URI=${SQL_URI:-postgresql://user:password@127.0.0.1:5432/database?sslmode=disable} \
        -e BATCH_PROCESSING=${BATCH_PROCESSING:-true} \
        -e BALANCE_ENABLED=${BALANCE_ENABLED:-true} \
        "${IMAGE_NAME}:${TAG}"
    
    echo "Container started: ${CONTAINER_NAME}"
    
    # Show logs
    docker logs -f "${CONTAINER_NAME}"
}

# Function to stop
stop() {
    echo "Stopping HTN Database Filler..."
    
    # Stop local process
    pkill -f "${BINARY_NAME}" || true
    
    # Stop Docker container
    if docker ps -aq -f "name=${CONTAINER_NAME}" | grep -q .; then
        docker stop "${CONTAINER_NAME}" || true
        echo "Container stopped: ${CONTAINER_NAME}"
    fi
}

# Function to clean
clean() {
    echo "Cleaning up..."
    
    # Remove binary
    rm -f "${BINARY_NAME}" || true
    
    # Remove Docker container
    if docker ps -aq -f "name=${CONTAINER_NAME}" | grep -q .; then
        docker stop "${CONTAINER_NAME}" || true
        docker rm "${CONTAINER_NAME}" || true
    fi
    
    # Remove Docker image
    docker rmi "${IMAGE_NAME}:${TAG}" || true
    
    echo "Cleanup completed!"
}

# Function to show status
status() {
    echo "Checking status..."
    
    # Check local process
    if pgrep -f "${BINARY_NAME}" > /dev/null; then
        echo "Local process: Running"
    else
        echo "Local process: Not running"
    fi
    
    # Check Docker container
    if docker ps -aq -f "name=${CONTAINER_NAME}" | grep -q .; then
        echo "Docker container: Running"
        docker ps -f "name=${CONTAINER_NAME}" --format "table {{.Names}}\t{{.Status}}"
    else
        echo "Docker container: Not running"
    fi
}

# Function to show logs
logs() {
    echo "Showing logs..."
    
    # Check Docker container
    if docker ps -aq -f "name=${CONTAINER_NAME}" | grep -q .; then
        docker logs -f "${CONTAINER_NAME}"
    else
        echo "No running container found. Showing local logs if available..."
        # Check if there are log files
        if [ -f "${BINARY_NAME}.log" ]; then
            tail -f "${BINARY_NAME}.log"
        else
            echo "No log files found."
        fi
    fi
}

# Function to test database connection
test_db() {
    echo "Testing database connection..."
    
    # Use psql to test connection
    if command -v psql &> /dev/null; then
        # Extract connection info from SQL_URI
        DB_URI=${SQL_URI:-postgresql://user:password@127.0.0.1:5432/database?sslmode=disable}
        
        # Simple connection test
        psql "${DB_URI}" -c "SELECT 1 AS test" 2>&1 || echo "Database connection failed"
    else
        echo "psql not found. Cannot test database connection."
    fi
}

# Function to test HTND connection
test_htnd() {
    echo "Testing HTND node connection..."
    
    HOST=${HTND_HOSTS_1:-127.0.0.1:42420}
    HOST_PART=${HOST%%:*}
    PORT_PART=${HOST##*:}
    
    echo "Testing connection to ${HOST_PART}:${PORT_PART}..."
    
    # Simple TCP connection test
    if nc -z "${HOST_PART}" "${PORT_PART}" 2>/dev/null; then
        echo "✓ HTND node is reachable"
    else
        echo "✗ HTND node is not reachable"
        echo "Check if HTND node is running and RPC port is open"
    fi
}

# Function to initialize database
init_db() {
    echo "Initializing database..."
    
    # Check if we can connect to database
    test_db
    
    echo "The application will create tables automatically on first run."
}

# Show usage
usage() {
    echo "HTN Database Filler Go - Build and Run Script"
    echo ""
    echo "Usage: $0 [command]"
    echo ""
    echo "Commands:"
    echo "  build          Build the application"
    echo "  run            Run the application locally"
    echo "  docker-build   Build Docker image"
    echo "  docker-run     Run in Docker container"
    echo "  stop           Stop running instances"
    echo "  clean          Clean up build artifacts"
    echo "  status         Show running status"
    echo "  logs           Show logs"
    echo "  test-db        Test database connection"
    echo "  test-htnd     Test HTND node connection"
    echo "  init-db       Initialize database"
    echo "  help          Show this help message"
    echo ""
    echo "Environment Variables:"
    echo "  HTND_HOSTS_1      HTND node host:port (default: 127.0.0.1:42420)"
    echo "  SQL_URI           PostgreSQL connection string (default: postgresql://user:password@127.0.0.1:5432/database?sslmode=disable)"
    echo "  BATCH_PROCESSING  Enable batch processing (default: true)"
    echo "  BALANCE_ENABLED   Enable balance processing (default: true)"
    echo ""
    echo "Examples:"
    echo "  # Build and run locally"
    echo "  HTND_HOSTS_1=192.168.1.100:42420 SQL_URI=postgresql://user:pass@localhost/htndb ./build_run.sh run"
    echo ""
    echo "  # Build and run in Docker"
    echo "  HTND_HOSTS_1=192.168.1.100:42420 SQL_URI=postgresql://user:pass@postgres/htndb ./build_run.sh docker-run"
}

# Main script logic
case "${1:-help}" in
    build|b)
        build
        ;;
    run|r)
        run
        ;;
    docker-build|db)
        build_docker
        ;;
    docker-run|dr)
        build_docker
        run_docker
        ;;
    stop|s)
        stop
        ;;
    clean|c)
        clean
        ;;
    status|st)
        status
        ;;
    logs|l)
        logs
        ;;
    test-db|td)
        test_db
        ;;
    test-htnd|th)
        test_htnd
        ;;
    init-db|id)
        init_db
        ;;
    help|h|--help|-h|"")
        usage
        ;;
    *)
        usage
        ;;
esac
