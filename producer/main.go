package main

import (
	"fmt"
	"log"
	"time"

	"github.com/IBM/sarama"
)

func main(){

	brokers := []string{"localhost:9092"}
	topic := "test-topic"

	// step 1: configure producer
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForAll

	// Create a producer
	producer, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		log.Fatalf("Failed to start producer: %v", err)
	}
	defer producer.Close()

	// Send 5 messages in a loop
	for i := 1; i <= 5; i++ {
		message := fmt.Sprintf("Hello Kafka from Go message #%d", i)
		msg := &sarama.ProducerMessage{
			Topic: topic,
			Value: sarama.StringEncoder(message),
		}

		partition, offset, err := producer.SendMessage(msg)
		if err != nil {
			log.Printf("Failed to send message #%d: %v", i, err)
		} else {
			log.Printf("Message sent: %s (partition=%d, offset=%d)", message, partition, offset)
		}

		time.Sleep(1 * time.Second) // slow down a bit for demo
	}
}