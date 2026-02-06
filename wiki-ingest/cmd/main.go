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
	"time"

	"github.com/IBM/sarama"
)

const (
	sseURL          = "https://stream.wikimedia.org/v2/stream/recentchange"
	kafkaBroker     = "localhost:9092"
	topicHumanEdits = "wiki-edits-human"
	topicBotEdits   = "wiki-edits-bot"
)

// WikiChange holds the filtered fields from Wikipedia's recent changes stream.
type WikiChange struct {
	User       string `json:"user"`
	Bot        bool   `json:"bot"`
	ServerName string `json:"server_name"`
	Title      string `json:"title"`
	Timestamp  int64  `json:"timestamp"`
	Comment    string `json:"comment"`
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

	// Counter for processed events (global across reconnects)
	var processed uint64
	var totalReceived uint64

	client := &http.Client{Timeout: 0}

	// Reconnect backoff: start 5s, cap 60s
	backoff := 5 * time.Second
	const maxBackoff = 60 * time.Second

	for {
		select {
		case <-ctx.Done():
			log.Printf("Shutting down. Total edits processed: %d", atomic.LoadUint64(&processed))
			return
		default:
		}

		log.Println("Connecting to SSE stream:", sseURL)
		req, err := http.NewRequestWithContext(ctx, "GET", sseURL, nil)
		if err != nil {
			log.Printf("Failed to create request: %v", err)
			time.Sleep(backoff)
			if backoff < maxBackoff {
				backoff += 5 * time.Second
			}
			continue
		}
		req.Header.Set("User-Agent", "wiki-ingest/1.0")
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Cache-Control", "no-cache")

		resp, err := client.Do(req)
		if err != nil {
			log.Printf("Failed to connect: %v; reconnecting in %v", err, backoff)
			time.Sleep(backoff)
			if backoff < maxBackoff {
				backoff += 5 * time.Second
			}
			continue
		}

		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			log.Printf("SSE returned status %d; reconnecting in %v", resp.StatusCode, backoff)
			time.Sleep(backoff)
			if backoff < maxBackoff {
				backoff += 5 * time.Second
			}
			continue
		}

		// Connection ok — reset backoff for next time
		backoff = 5 * time.Second
		log.Println("Connected to SSE stream, reading events...")

		// Read until stream ends or error (server/proxy often close long-lived connections)
		streamErr := readSSEStream(ctx, resp, &processed, &totalReceived, producer)
		resp.Body.Close()

		if streamErr != nil {
			log.Printf("Stream ended: %v; reconnecting in %v", streamErr, backoff)
		}
		time.Sleep(backoff)
		if backoff < maxBackoff {
			backoff += 5 * time.Second
		}
	}
}

// readSSEStream reads the SSE response body and forwards events to Kafka.
// Returns when the stream ends, context is cancelled, or an error occurs.
func readSSEStream(ctx context.Context, resp *http.Response, processed, totalReceived *uint64, producer sarama.SyncProducer) error {
	scanner := bufio.NewScanner(resp.Body)
	var currentEvent strings.Builder
	var inData bool

	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := scanner.Text()

		if line == "" {
			if currentEvent.Len() > 0 {
				eventData := currentEvent.String()
				currentEvent.Reset()
				inData = false

				if len(eventData) > 0 {
					total := atomic.AddUint64(totalReceived, 1)
					if total <= 5 {
						log.Printf("Received event #%d, data length: %d", total, len(eventData))
					}

					var change WikiChange
					if err := json.Unmarshal([]byte(eventData), &change); err != nil {
						if total%1000 == 0 {
							log.Printf("JSON parse error: %v", err)
						}
						continue
					}

					targetTopic := topicHumanEdits
					if change.Bot {
						targetTopic = topicBotEdits
					}

					payload, err := json.Marshal(change)
					if err != nil {
						log.Printf("JSON marshal error: %v", err)
						continue
					}

					_, _, err = producer.SendMessage(&sarama.ProducerMessage{
						Topic: targetTopic,
						Value: sarama.ByteEncoder(payload),
					})
					if err != nil {
						log.Printf("Kafka send error (%s): %v", targetTopic, err)
						continue
					}

					count := atomic.AddUint64(processed, 1)
					if count%100 == 0 {
						log.Printf("Processed %d edits (total received: %d) → topic: %s",
							count, atomic.LoadUint64(totalReceived), targetTopic)
					}
				}
			}
			continue
		}

		if strings.HasPrefix(line, "data: ") {
			data := strings.TrimPrefix(line, "data: ")
			if inData {
				currentEvent.WriteString("\n")
			}
			currentEvent.WriteString(data)
			inData = true
		}
	}

	if err := scanner.Err(); err != nil {
		return err
	}
	return nil
}
