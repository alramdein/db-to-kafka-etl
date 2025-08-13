package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"

	"github.com/joho/godotenv"
)

func main() {
	// Load environment variables
	if err := godotenv.Load(); err != nil {
		log.Printf("Warning: Could not load .env file: %v", err)
	}

	// Parse command line flags
	tableName := flag.String("table", "", "Table name to extract data from (required)")
	flag.Parse()

	if *tableName == "" {
		log.Fatal("Table name is required. Use -table flag to specify it.")
	}

	// Create context for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Setup signal handling for graceful shutdown
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-signalChan
		log.Println("Received shutdown signal, shutting down gracefully...")
		cancel()
	}()

	// Start the data pipeline
	if err := runDataPipeline(ctx, *tableName); err != nil {
		log.Fatalf("Data pipeline failed: %v", err)
	}

	log.Println("Data pipeline completed successfully")
}

func runDataPipeline(ctx context.Context, tableName string) error {
	// Initialize database extractor
	extractor, err := NewDatabaseExtractor()
	if err != nil {
		return err
	}
	defer extractor.Close()

	// Initialize Kafka loader
	loader, err := NewKafkaLoader()
	if err != nil {
		return err
	}
	defer loader.Close()

	// Get worker count from environment
	workerCountStr := os.Getenv("WORKER_COUNT")
	workerCount, err := strconv.Atoi(workerCountStr)
	if err != nil {
		workerCount = 5 // default worker count
	}

	log.Printf("Starting data pipeline with %d workers for table: %s", workerCount, tableName)

	// Create channels for communication between components
	batchChan := make(chan []Record, workerCount*2) // Buffer for better throughput
	errorChan := make(chan error, workerCount+1)    // +1 for extractor errors

	// Start worker goroutines
	var wg sync.WaitGroup
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			loader.ProcessBatches(batchChan, errorChan, workerID)
		}(i)
	}

	// Start extractor in a separate goroutine
	extractorDone := make(chan struct{})
	go func() {
		defer close(extractorDone)
		extractor.ExtractWithPagination(tableName, batchChan, errorChan)
	}()

	// Monitor for errors and completion
	var pipelineError error

	select {
	case <-ctx.Done():
		log.Println("Pipeline cancelled by context")
		pipelineError = ctx.Err()
	case err := <-errorChan:
		log.Printf("Pipeline error: %v", err)
		pipelineError = err
	case <-extractorDone:
		log.Println("Extraction completed, waiting for workers to finish...")
		// Wait for all workers to complete processing remaining batches
		wg.Wait()
		log.Println("All workers completed")
	}

	// Check for any remaining errors
	select {
	case err := <-errorChan:
		if pipelineError == nil {
			pipelineError = err
		}
	default:
		// No more errors
	}

	return pipelineError
}

// Config holds the application configuration
type Config struct {
	DatabaseHost     string
	DatabasePort     string
	DatabaseUser     string
	DatabasePassword string
	DatabaseName     string
	DatabaseSSLMode  string
	DatabaseSchema   string
	KafkaBrokers     string
	KafkaTopic       string
	KafkaClientID    string
	BatchSize        int
	WorkerCount      int
	QueryLimit       int
}

// LoadConfig loads configuration from environment variables
func LoadConfig() (*Config, error) {
	config := &Config{
		DatabaseHost:     os.Getenv("DB_HOST"),
		DatabasePort:     os.Getenv("DB_PORT"),
		DatabaseUser:     os.Getenv("DB_USERNAME"),
		DatabasePassword: os.Getenv("DB_PASSWORD"),
		DatabaseName:     os.Getenv("DB_NAME"),
		DatabaseSSLMode:  os.Getenv("DB_SSL_MODE"),
		DatabaseSchema:   os.Getenv("DB_SCHEMA_NAME"),
		KafkaBrokers:     os.Getenv("KAFKA_BROKERS"),
		KafkaTopic:       os.Getenv("KAFKA_TOPIC"),
		KafkaClientID:    os.Getenv("KAFKA_CLIENT_ID"),
	}

	// Parse numeric configurations with defaults
	batchSizeStr := os.Getenv("BATCH_SIZE")
	if batchSizeStr != "" {
		if batchSize, err := strconv.Atoi(batchSizeStr); err == nil {
			config.BatchSize = batchSize
		}
	}
	if config.BatchSize == 0 {
		config.BatchSize = 1000
	}

	workerCountStr := os.Getenv("WORKER_COUNT")
	if workerCountStr != "" {
		if workerCount, err := strconv.Atoi(workerCountStr); err == nil {
			config.WorkerCount = workerCount
		}
	}
	if config.WorkerCount == 0 {
		config.WorkerCount = 5
	}

	queryLimitStr := os.Getenv("QUERY_LIMIT")
	if queryLimitStr != "" {
		if queryLimit, err := strconv.Atoi(queryLimitStr); err == nil {
			config.QueryLimit = queryLimit
		}
	}
	if config.QueryLimit == 0 {
		config.QueryLimit = 10000
	}

	return config, nil
}

// PrintConfig prints the current configuration (without sensitive data)
func PrintConfig(config *Config) {
	log.Println("=== Configuration ===")
	log.Printf("Database Host: %s", config.DatabaseHost)
	log.Printf("Database Port: %s", config.DatabasePort)
	log.Printf("Database Name: %s", config.DatabaseName)
	log.Printf("Database Schema: %s", config.DatabaseSchema)
	log.Printf("Kafka Brokers: %s", config.KafkaBrokers)
	log.Printf("Kafka Topic: %s", config.KafkaTopic)
	log.Printf("Kafka Client ID: %s", config.KafkaClientID)
	log.Printf("Batch Size: %d", config.BatchSize)
	log.Printf("Worker Count: %d", config.WorkerCount)
	log.Printf("Query Limit: %d", config.QueryLimit)
	log.Println("====================")
}
