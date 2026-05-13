package main

import (
	"log"
	"os"

	"pz14-rabbitmq/services/worker/internal/consumer"

	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	rabbitURL := getEnv("RABBIT_URL", "amqp://guest:guest@localhost:5672/")

	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		log.Fatalf("failed to connect to RabbitMQ: %v", err)
	}
	defer conn.Close()

	worker, err := consumer.NewWorker(conn)
	if err != nil {
		log.Fatalf("failed to create worker: %v", err)
	}

	log.Println("RabbitMQ consumer started, waiting for task_jobs")
	if err := worker.Run(); err != nil {
		log.Fatalf("worker failed: %v", err)
	}
}

func getEnv(name, fallback string) string {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	return value
}
