package main

import (
	"database/sql"
	"fmt"
	"log"
	"os"
	"strconv"

	_ "github.com/lib/pq"
)

// Record represents a data record from the database
type Record struct {
	ID        int64       `json:"id"`
	Data      interface{} `json:"data"`
	CreatedAt string      `json:"created_at"`
}

// DatabaseExtractor handles database operations
type DatabaseExtractor struct {
	db *sql.DB
}

// NewDatabaseExtractor creates a new database extractor
func NewDatabaseExtractor() (*DatabaseExtractor, error) {
	host := os.Getenv("DB_HOST")
	port := os.Getenv("DB_PORT")
	user := os.Getenv("DB_USERNAME")
	password := os.Getenv("DB_PASSWORD")
	dbname := os.Getenv("DB_NAME")
	sslmode := os.Getenv("DB_SSL_MODE")

	if sslmode == "" {
		sslmode = "disable"
	}

	psqlInfo := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=%s",
		host, port, user, password, dbname, sslmode)

	db, err := sql.Open("postgres", psqlInfo)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	if err = db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	log.Println("Successfully connected to database")
	return &DatabaseExtractor{db: db}, nil
}

// Close closes the database connection
func (de *DatabaseExtractor) Close() error {
	if de.db != nil {
		return de.db.Close()
	}
	return nil
}

// ExtractBatch extracts a batch of records from the database
func (de *DatabaseExtractor) ExtractBatch(tableName string, offset, limit int) ([]Record, error) {
	schemaName := os.Getenv("DB_SCHEMA_NAME")
	fullTableName := tableName
	if schemaName != "" {
		fullTableName = fmt.Sprintf("%s.%s", schemaName, tableName)
	}

	query := fmt.Sprintf(`
		SELECT id, 
			   row_to_json(%s.*) as data, 
			   created_at::text 
		FROM %s 
		ORDER BY id 
		LIMIT $1 OFFSET $2
	`, tableName, fullTableName)

	rows, err := de.db.Query(query, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("failed to execute query: %w", err)
	}
	defer rows.Close()

	var records []Record
	for rows.Next() {
		var record Record
		var dataJSON sql.NullString

		err := rows.Scan(&record.ID, &dataJSON, &record.CreatedAt)
		if err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}

		if dataJSON.Valid {
			record.Data = dataJSON.String
		}

		records = append(records, record)
	}

	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating rows: %w", err)
	}

	return records, nil
}

// GetTotalCount returns the total count of records in the table
func (de *DatabaseExtractor) GetTotalCount(tableName string) (int, error) {
	schemaName := os.Getenv("DB_SCHEMA_NAME")
	fullTableName := tableName
	if schemaName != "" {
		fullTableName = fmt.Sprintf("%s.%s", schemaName, tableName)
	}

	query := fmt.Sprintf("SELECT COUNT(*) FROM %s", fullTableName)

	var count int
	err := de.db.QueryRow(query).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to get count: %w", err)
	}

	return count, nil
}

// ExtractWithPagination extracts data with pagination and sends to channel
func (de *DatabaseExtractor) ExtractWithPagination(tableName string, batchChan chan<- []Record, errorChan chan<- error) {
	defer close(batchChan)

	batchSizeStr := os.Getenv("BATCH_SIZE")
	batchSize, err := strconv.Atoi(batchSizeStr)
	if err != nil {
		batchSize = 1000 // default batch size
	}

	totalCount, err := de.GetTotalCount(tableName)
	if err != nil {
		errorChan <- fmt.Errorf("failed to get total count: %w", err)
		return
	}

	log.Printf("Total records to extract: %d", totalCount)
	log.Printf("Batch size: %d", batchSize)

	for offset := 0; offset < totalCount; offset += batchSize {
		records, err := de.ExtractBatch(tableName, offset, batchSize)
		if err != nil {
			errorChan <- fmt.Errorf("failed to extract batch at offset %d: %w", offset, err)
			return
		}

		if len(records) == 0 {
			break
		}

		log.Printf("Extracted batch: offset=%d, count=%d", offset, len(records))
		batchChan <- records
	}

	log.Println("Data extraction completed")
}
