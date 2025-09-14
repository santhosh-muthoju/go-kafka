package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"

	"github.com/IBM/sarama"
	"github.com/gofiber/fiber/v2"
)

type Comment struct{
	Text string `form:"text" json:"text"`
}

func main(){
	app := fiber.New()
	api := app.Group("/api/v1")
	api.Post("/comments", CreateComment)
	app.Listen(":3000")
}


func ConnectToProducer(brokersUrl []string)(sarama.SyncProducer, error){
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 5

	conn, err := sarama.NewSyncProducer(brokersUrl, config)
	if err != nil{
		return  nil, err
	}
	return conn, nil
}

//
func PushCommentToQueue(topic string, message []byte) error{
	brokersUrl := []string{"localhost:9092"}
	producer, err := ConnectToProducer(brokersUrl)
	if err != nil{
		return err
	}
	defer producer.Close()	

	msg := &sarama.ProducerMessage{
		Topic: topic,
		Value: sarama.StringEncoder(message),
	}

	partition, offset, err := producer.SendMessage(msg)
	if err != nil{
		return  err
	}

	fmt.Printf("Message is stored in topic(%s)/partititon(%d)/offset(%d)\n", topic, partition, offset)
	return nil
}

func CreateComment(c *fiber.Ctx)error{
	cmt := new(Comment)
	if err := c.BodyParser(cmt); err != nil {
		log.Println(err)
		c.Status(http.StatusBadRequest).JSON(&fiber.Map{
			"success": false,
			"message": err,
		})
		return  err
	}

	cmtInBytes, err := json.Marshal(cmt)
	if err != nil{
		log.Println(err)
		c.Status(http.StatusBadRequest).JSON(&fiber.Map{
			"success": false,
			"message": err,
		})
		return  err
	}

    if err := PushCommentToQueue("comments", cmtInBytes); err != nil {
        log.Println(err)
        c.Status(http.StatusInternalServerError).JSON(&fiber.Map{
            "success": false,
            "message": "failed to push comment to queue",
        })
        return err
    }

    return c.JSON(&fiber.Map{
        "success": true,
        "message": "comment pushed successfully",
        "comment": cmt,
    })
}