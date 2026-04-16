package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	topic := "raw_data"
	broker := "kafka:9092"

	log.Println("Producer started. Waiting for Kafka TCP port...")
	waitForKafka(broker)

	log.Println("Kafka port is open! Creating topic if not exists...")
	createTopicIfNotExists(broker, topic)

	writer := &kafka.Writer{
		Addr:                   kafka.TCP(broker),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		MaxAttempts:            10,
		RequiredAcks:           kafka.RequireNone,
		AllowAutoTopicCreation: true,
		Async:                  false,
		BatchSize:              5000,
		BatchTimeout:           5 * time.Millisecond,
		BatchBytes:             10 * 1024 * 1024,
	}
	defer writer.Close()

	files := []string{"MOCK_DATA.csv"}
	for i := 1; i <= 9; i++ {
		files = append(files, fmt.Sprintf("MOCK_DATA (%d).csv", i))
	}

	totalStart := time.Now()
	totalRows := 0

	for fileIdx, fileName := range files {
		filePath := fmt.Sprintf("/data/%s", fileName)
		log.Printf("Starting %s (offset=%d)...", filePath, fileIdx*1000)

		rows, err := processFile(filePath, writer, fileIdx)
		if err != nil {
			log.Printf("Error processing %s: %v", fileName, err)
			continue
		}
		totalRows += rows
	}

	elapsed := time.Since(totalStart)
	log.Printf("All files done. %d total rows in %v (%.0f rows/sec)",
		totalRows, elapsed, float64(totalRows)/elapsed.Seconds())

	select {}
}

func waitForKafka(broker string) {
	for i := 0; i < 30; i++ {
		conn, err := net.DialTimeout("tcp", broker, 2*time.Second)
		if err == nil {
			conn.Close()
			return
		}
		log.Printf("Attempt %d: Kafka port not ready yet...", i+1)
		time.Sleep(3 * time.Second)
	}
	log.Fatalf("Could not connect to Kafka TCP port after several attempts")
}

func createTopicIfNotExists(broker, topic string) {
	conn, err := kafka.Dial("tcp", broker)
	if err != nil {
		log.Printf("Failed to dial Kafka for topic creation: %v", err)
		return
	}
	defer conn.Close()

	err = conn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     4,
		ReplicationFactor: 1,
	})
	if err != nil {
		log.Printf("Topic creation notice: %v", err)
	} else {
		log.Println("Topic 'raw_data' successfully created!")
	}
	time.Sleep(2 * time.Second)
}

func offsetInt(value string, offset int) interface{} {
	n, err := strconv.Atoi(value)
	if err != nil {
		return value
	}
	return n + offset
}

func processFile(path string, writer *kafka.Writer, fileIdx int) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	reader := csv.NewReader(f)
	reader.LazyQuotes = true

	headers, err := reader.Read()
	if err != nil {
		return 0, fmt.Errorf("error reading headers: %v", err)
	}

	offset := fileIdx * 1000

	offsetFields := map[string]bool{
		"id":               true,
		"sale_customer_id": true,
		"sale_seller_id":   true,
		"sale_product_id":  true,
	}

	count := 0
	const batchLimit = 2000
	batch := make([]kafka.Message, 0, batchLimit)

	for {
		record, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Printf("Line %d read error: %v", count+1, err)
			continue
		}

		messageMap := make(map[string]interface{}, len(headers))
		for i, value := range record {
			if i < len(headers) {
				if offsetFields[headers[i]] {
					messageMap[headers[i]] = offsetInt(value, offset)
				} else {
					messageMap[headers[i]] = value
				}
			}
		}

		jsonData, err := json.Marshal(messageMap)
		if err != nil {
			log.Printf("JSON marshal error at line %d: %v", count+1, err)
			continue
		}

		batch = append(batch, kafka.Message{
			//Key:   []byte(record[0]),
			Value: jsonData,
		})
		count++

		if len(batch) >= batchLimit {
			if err := writer.WriteMessages(context.Background(), batch...); err != nil {
				return count, fmt.Errorf("kafka write error at row %d: %v", count, err)
			}
			batch = batch[:0]

			if count%5000 == 0 {
				log.Printf("  ... sent %d rows from %s", count, path)
			}
		}
	}

	if len(batch) > 0 {
		if err := writer.WriteMessages(context.Background(), batch...); err != nil {
			return count, fmt.Errorf("kafka final batch write error: %v", err)
		}
	}

	log.Printf("Finished %s: %d rows sent (id range: %d-%d)", path, count, offset+1, offset+count)
	return count, nil
}