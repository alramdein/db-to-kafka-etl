package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"

	"github.com/IBM/sarama"
)

// KafkaLoader handles Kafka operations
type KafkaLoader struct {
	producer sarama.SyncProducer
	topic    string
}

// NewKafkaLoader creates a new Kafka loader
func NewKafkaLoader() (*KafkaLoader, error) {
	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	topic := os.Getenv("KAFKA_TOPIC")
	clientID := os.Getenv("KAFKA_CLIENT_ID")

	if clientID == "" {
		clientID = "data-extractor"
	}

	config := sarama.NewConfig()
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 3
	config.Producer.Return.Successes = true
	config.ClientID = clientID

	producer, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		return nil, fmt.Errorf("failed to create Kafka producer: %w", err)
	}

	log.Printf("Connected to Kafka brokers: %v", brokers)
	return &KafkaLoader{
		producer: producer,
		topic:    topic,
	}, nil
}

// Close closes the Kafka producer
func (kl *KafkaLoader) Close() error {
	if kl.producer != nil {
		return kl.producer.Close()
	}
	return nil
}

// LoadBatch loads a batch of records to Kafka
func (kl *KafkaLoader) LoadBatch(records []Record) error {
	if len(records) == 0 {
		return nil
	}

	messages := make([]*sarama.ProducerMessage, len(records))

	for i, record := range records {
		// Convert record to JSON
		recordJSON, err := json.Marshal(record)
		if err != nil {
			return fmt.Errorf("failed to marshal record %d: %w", record.ID, err)
		}

		messages[i] = &sarama.ProducerMessage{
			Topic: kl.topic,
			Key:   sarama.StringEncoder(fmt.Sprintf("%d", record.ID)),
			Value: sarama.ByteEncoder(recordJSON),
		}
	}

	// Send all messages in the batch
	for _, message := range messages {
		partition, offset, err := kl.producer.SendMessage(message)
		if err != nil {
			return fmt.Errorf("failed to send message: %w", err)
		}
		log.Printf("Message sent to partition %d at offset %d", partition, offset)
	}

	log.Printf("Successfully loaded batch of %d records to Kafka topic: %s", len(records), kl.topic)
	return nil
}

// LoadBatchAsync loads a batch of records to Kafka asynchronously
func (kl *KafkaLoader) LoadBatchAsync(records []Record) error {
	if len(records) == 0 {
		return nil
	}

	var wg sync.WaitGroup
	errorChan := make(chan error, len(records))

	for _, record := range records {
		wg.Add(1)
		go func(r Record) {
			defer wg.Done()

			// Convert record to JSON
			recordJSON, err := json.Marshal(r)
			if err != nil {
				errorChan <- fmt.Errorf("failed to marshal record %d: %w", r.ID, err)
				return
			}

			message := &sarama.ProducerMessage{
				Topic: kl.topic,
				Key:   sarama.StringEncoder(fmt.Sprintf("%d", r.ID)),
				Value: sarama.ByteEncoder(recordJSON),
			}

			partition, offset, err := kl.producer.SendMessage(message)
			if err != nil {
				errorChan <- fmt.Errorf("failed to send message for record %d: %w", r.ID, err)
				return
			}

			log.Printf("Record %d sent to partition %d at offset %d", r.ID, partition, offset)
		}(record)
	}

	wg.Wait()
	close(errorChan)

	// Check for errors
	var errors []error
	for err := range errorChan {
		errors = append(errors, err)
	}

	if len(errors) > 0 {
		return fmt.Errorf("encountered %d errors while loading batch: %v", len(errors), errors[0])
	}

	log.Printf("Successfully loaded batch of %d records to Kafka topic: %s (async)", len(records), kl.topic)
	return nil
}

// ProcessBatches processes batches from a channel and loads them to Kafka
func (kl *KafkaLoader) ProcessBatches(batchChan <-chan []Record, errorChan chan<- error, workerID int) {
	log.Printf("Worker %d started", workerID)

	for batch := range batchChan {
		log.Printf("Worker %d processing batch of %d records", workerID, len(batch))

		err := kl.LoadBatch(batch)
		if err != nil {
			errorChan <- fmt.Errorf("worker %d failed to load batch: %w", workerID, err)
			continue
		}

		log.Printf("Worker %d completed batch", workerID)
	}

	log.Printf("Worker %d finished", workerID)
}
