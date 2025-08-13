# Data Pipeline: Database to Kafka

This application extracts data from a PostgreSQL database and loads it into a Kafka topic with concurrent processing and batching.

## Features

- ✅ Database connection with configurable credentials
- ✅ Concurrent data extraction with batching
- ✅ Kafka producer with error handling
- ✅ Configurable worker pools for parallel processing
- ✅ Graceful shutdown handling
- ✅ Environment-based configuration

## Configuration

The application uses environment variables from `.env` file:

### Database Configuration
- `DB_HOST` - Database host
- `DB_PORT` - Database port
- `DB_USERNAME` - Database username
- `DB_PASSWORD` - Database password
- `DB_NAME` - Database name
- `DB_SSL_MODE` - SSL mode (require/disable)
- `DB_SCHEMA_NAME` - Database schema name

### Kafka Configuration
- `KAFKA_BROKERS` - Comma-separated list of Kafka brokers
- `KAFKA_TOPIC` - Kafka topic to publish data
- `KAFKA_CLIENT_ID` - Kafka client identifier

### Processing Configuration
- `BATCH_SIZE` - Number of records per batch (default: 1000)
- `WORKER_COUNT` - Number of concurrent workers (default: 5)
- `QUERY_LIMIT` - Maximum records to query (default: 10000)

## Usage

### Prerequisites

1. Go 1.23 or later
2. PostgreSQL database
3. Kafka cluster

### Installation

```bash
go mod download
```

### Running the Application

```bash
go run . -table your_table_name
```

Example:
```bash
go run . -table users
```

### Building the Application

```bash
go build -o data-pipeline
./data-pipeline -table your_table_name
```

## Architecture

### Components

1. **DatabaseExtractor** (`extractor.go`)
   - Connects to PostgreSQL database
   - Extracts data in batches with pagination
   - Converts rows to JSON format
   - Sends batches to processing channel

2. **KafkaLoader** (`load.go`)
   - Connects to Kafka cluster
   - Receives batches from channel
   - Publishes messages to Kafka topic
   - Handles errors and retries

3. **Main Pipeline** (`main.go`)
   - Orchestrates the entire process
   - Manages worker pools
   - Handles graceful shutdown
   - Monitors errors

### Data Flow

```
Database → Extractor → Channel → Workers → Kafka
```

1. **Extractor** reads data from database in batches
2. **Channel** buffers batches for processing
3. **Workers** process batches concurrently
4. **Kafka** receives and stores the data

### Concurrency Model

- **Single Extractor**: One goroutine extracts data from database
- **Multiple Workers**: Configurable number of worker goroutines process batches
- **Channel Buffering**: Buffered channel prevents blocking between extraction and loading

## Error Handling

- Database connection errors
- Kafka connection errors
- Batch processing errors
- Graceful shutdown on SIGINT/SIGTERM

## Performance Tuning

### Batch Size
- Larger batches = fewer database queries, more memory usage
- Smaller batches = more database queries, less memory usage
- Recommended: 1000-5000 records per batch

### Worker Count
- More workers = higher parallelism, more resource usage
- Fewer workers = lower parallelism, less resource usage
- Recommended: 3-10 workers

### Channel Buffer
- Currently set to `workerCount * 2`
- Prevents blocking between extraction and processing
- Adjust based on processing speed differences

## Monitoring

The application logs:
- Connection status
- Batch processing progress
- Worker activity
- Error details
- Completion status

## Example Output

```
2025/08/12 10:00:01 Successfully connected to database
2025/08/12 10:00:02 Connected to Kafka brokers: [localhost:9092]
2025/08/12 10:00:02 Starting data pipeline with 5 workers for table: users
2025/08/12 10:00:02 Total records to extract: 15000
2025/08/12 10:00:02 Batch size: 1000
2025/08/12 10:00:02 Worker 0 started
2025/08/12 10:00:02 Worker 1 started
2025/08/12 10:00:03 Extracted batch: offset=0, count=1000
2025/08/12 10:00:03 Worker 0 processing batch of 1000 records
2025/08/12 10:00:04 Successfully loaded batch of 1000 records to Kafka topic: data_topic
2025/08/12 10:00:04 Worker 0 completed batch
```
