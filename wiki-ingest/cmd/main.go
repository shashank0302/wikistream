package main

import (
	"bufio"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"

	"github.com/IBM/sarama"
)

const (
	sseURL      = "https://stream.wikimedia.org/v2/stream/recentchange"
	kafkaBroker = "localhost:9092"
	kafkaTopic  = "wiki-edits"
)

// WikiChange holds the filtered fields from Wikipedia's recent changes stream.
type WikiChange struct {
	User       string `json:"user"`
	Bot        bool   `json:"bot"`
	ServerName string `json:"server_name"`
	Timestamp  int64  `json:"timestamp"`
}

func main() {
	log.Println("Starting wiki-ingest producer...")

	// --- Kafka Producer Setup ---
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForLocal
	config.Producer.Retry.Max = 3

	producer, err := sarama.NewSyncProducer([]string{kafkaBroker}, config)
	if err != nil {
		// Fail fast: panic if Kafka is unreachable
		panic("Failed to connect to Kafka: " + err.Error())
	}
	defer producer.Close()
	log.Println("Connected to Kafka at", kafkaBroker)

	// Context for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle shutdown signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigChan
		log.Println("Shutdown signal received, stopping...")
		cancel()
	}()

	// Counter for processed events
	var processed uint64
	var totalReceived uint64

	log.Println("Connecting to SSE stream:", sseURL)

	// --- Direct HTTP SSE Client ---
	req, err := http.NewRequestWithContext(ctx, "GET", sseURL, nil)
	if err != nil {
		log.Fatalf("Failed to create request: %v", err)
	}
	req.Header.Set("User-Agent", "wiki-ingest/1.0")
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")

	client := &http.Client{
		Timeout: 0, // No timeout for streaming
	}

	resp, err := client.Do(req)
	if err != nil {
		log.Fatalf("Failed to connect to SSE stream: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		log.Fatalf("SSE stream returned status: %d", resp.StatusCode)
	}

	log.Println("Connected to SSE stream, reading events...")

	// --- SSE Parser ---
	scanner := bufio.NewScanner(resp.Body)
	var currentEvent strings.Builder
	var inData bool

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			log.Println("Context cancelled, stopping...")
			return
		default:
		}

		line := scanner.Text()

		// Empty line indicates end of event
		if line == "" {
			if currentEvent.Len() > 0 {
				eventData := currentEvent.String()
				currentEvent.Reset()
				inData = false

				// Process the event
				if len(eventData) > 0 {
					total := atomic.AddUint64(&totalReceived, 1)

					// Log first few events
					if total <= 5 {
						log.Printf("Received event #%d, data length: %d", total, len(eventData))
					}

					// Parse JSON
					var change WikiChange
					if err := json.Unmarshal([]byte(eventData), &change); err != nil {
						if total%1000 == 0 {
							log.Printf("JSON parse error: %v", err)
						}
						continue
					}

					// Skip bot edits
					if change.Bot {
						if total%1000 == 0 {
							log.Printf("Received %d total events (%d bots skipped, %d human edits processed)",
								total, total-atomic.LoadUint64(&processed)-1, atomic.LoadUint64(&processed))
						}
						continue
					}

					// Marshal filtered struct
					payload, err := json.Marshal(change)
					if err != nil {
						log.Printf("JSON marshal error: %v", err)
						continue
					}

					// Publish to Kafka
					msg := &sarama.ProducerMessage{
						Topic: kafkaTopic,
						Value: sarama.ByteEncoder(payload),
					}

					_, _, err = producer.SendMessage(msg)
					if err != nil {
						log.Printf("Kafka send error: %v", err)
						continue
					}

					// Increment and log
					count := atomic.AddUint64(&processed, 1)
					if count%100 == 0 {
						log.Printf("Processed %d human edits (total received: %d)", count, atomic.LoadUint64(&totalReceived))
					}
				}
			}
			continue
		}

		// Parse SSE format: "field: value"
		if strings.HasPrefix(line, "data: ") {
			data := strings.TrimPrefix(line, "data: ")
			if inData {
				currentEvent.WriteString("\n")
			}
			currentEvent.WriteString(data)
			inData = true
		} else if strings.HasPrefix(line, "event: ") || strings.HasPrefix(line, "id: ") {
			// Skip event type and id lines for now
			continue
		}
	}

	if err := scanner.Err(); err != nil {
		log.Fatalf("Error reading SSE stream: %v", err)
	}

	log.Printf("Shutting down. Total human edits processed: %d", atomic.LoadUint64(&processed))
}
