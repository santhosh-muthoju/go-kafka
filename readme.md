### Kafka Go Example

This project demonstrates a simple producer and consumer using Go, [Fiber](https://gofiber.io/), and [Sarama](https://github.com/Shopify/sarama) for Apache Kafka.

#### How it works

- The **producer** ([producer/producer.go](producer/producer.go)) exposes a REST API at `localhost:3000/api/v1/comments`. When you send a POST request, it produces a message to the Kafka topic `comments`.
- The **consumer** ([worker/worker.go](worker/worker.go)) listens to the `comments` topic and logs received messages.

---

### Test it out!

1. **Start Kafka** (make sure Kafka is running on `localhost:9092`).

2. **Run the consumer** in one terminal:
   ```sh
   go run worker/worker.go
   ```

3. **Run the producer** in another terminal:
   ```sh
   go run producer/producer.go
   ```

4. **Send a POST request to `localhost:3000`**:

   This will produce a message in Apache Kafka and the consumer will process it.

   ```bash
   curl --location --request POST 'http://localhost:3000/api/v1/comments' \
   --header 'Content-Type: application/json' \
   --data-raw '{ "text":"message 1" }'

   curl --location --request POST 'http://localhost:3000/api/v1/comments' \
   --header 'Content-Type: application/json' \
   --data-raw '{ "text":"message 2" }'
   ```

5. **Check the consumer output** to see the received messages.

---

#### Project structure

- [producer/producer.go](producer/producer.go): REST API server and Kafka producer
- [worker/worker.go](worker/worker.go): Kafka consumer
- [go.mod](go.mod):