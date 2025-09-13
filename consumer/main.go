package main

import (
	"fmt"
	"log"

	"github.com/IBM/sarama"
)

func main() {
	// create a consumer
	brokers := []string{"localhost:9092"}
	consumer, err := sarama.NewConsumer(brokers, nil)
	if err != nil {
		log.Fatalf("Failed to create consumer: %v", err)
	}
	defer consumer.Close()

	//partition 0
	partitionConsumer, err := consumer.ConsumePartition("test-topic", 0, sarama.OffsetOldest)
	if err != nil {
		log.Fatalf("Failed to start partition  consumer: %v", err)
	}
	defer partitionConsumer.Close()

	fmt.Println("Consumer started... waiting for messages")

	for msg := range partitionConsumer.Messages() {
		fmt.Printf("Received message: %s (offset %d)\n", string(msg.Value), msg.Offset)
	}
}
