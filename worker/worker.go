package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/IBM/sarama"
)

func main(){
	topic := "comments"
	consumerUrl := []string{"localhost:9092"}
	worker, err := ConnectToConsumer(consumerUrl)
	if err != nil{
		panic(err)
	}

	consumer, err := worker.ConsumePartition(topic, 0, sarama.OffsetOldest)
	if err != nil{
		panic(err)
	}

	log.Println("consumer started")

	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	msgCount := 0
	doneChan := make(chan struct{})

	go func(){
		for {
			select{
			case err := <-consumer.Errors():
				log.Println(err)
			case msg := <-consumer.Messages():
				msgCount++
				log.Printf("Received message count: %d | Topic (%s) | Message(%s)\n", msgCount, string(msg.Topic), string(msg.Value))
			case <-sigchan:
				log.Println("Interruption detected")
				doneChan <- struct{}{}
			}
		}
	}()

	<- doneChan
	log.Println("Processed", msgCount, "messages")
	
	if err := worker.Close(); err != nil{
		panic(err)
	}
}

func ConnectToConsumer(brokersUrl []string)(sarama.Consumer, error){
	config := sarama.NewConfig()
	config.Consumer.Return.Errors = true
	conn, err := sarama.NewConsumer(brokersUrl, config)
	if err != nil{
		return  nil, err
	}
	return  conn, nil
}